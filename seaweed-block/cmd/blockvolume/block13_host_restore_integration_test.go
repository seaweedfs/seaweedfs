//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A START WITH A RESTORE. The volume's server is gone and the record still names
// it. The call says what its sender has read in the record and that the old
// server is off:
//
//	POST /start {volume, seen, disk, name, args, restore: {at, history, from, fenced: "off"}}
//
// The position belongs to the call: it is not in the wish, and neither the
// program's own restarts nor `again` have it. A refusal of the position is
// final for the call: "down", with the reason
//
//	not_at_restore   the record is not what the call names. The wish still says
//	                 run, and another server may hold the volume: the answer
//	                 names the next step
//	old_copy_here    the disk has a copy of this volume that has served before
//
// The old server is another process on the same machine, started without the
// program, on another directory. It is off when it was killed.

const (
	keptBlock = 5 // in the last save
	lostBlock = 6 // acknowledged after it
)

var keptBytes, lostBytes = fill("in the last save"), fill("after that save!")

// holderGone lets another server hold the volume, save it once and write on,
// and ends it. It returns what the record shows then.
func holderGone(t *testing.T, w *wished) layout.Head {
	t.Helper()
	v := oldServer(t, w, "old-server")
	w.serveAndSave(t, v, keptBytes)
	c := w.p.serve(t, v, w.a.nvme)
	c.write(t, lostBlock, lostBytes)
	c.flush(t)
	c.close()
	v.kill(t)
	return w.p.record(t)
}

func oldServer(t *testing.T, w *wished, name string) *daemon {
	t.Helper()
	return w.p.h.start(t, name, w.p.h.volume, w.p.args("s9", w.p.base, w.a, scheduleOff...)...)
}

func (w *wished) serveAndSave(t *testing.T, v *daemon, block []byte) {
	t.Helper()
	c := w.p.serve(t, v, w.a.nvme)
	c.write(t, keptBlock, block)
	c.flush(t)
	c.close()
	if code := w.cut(t, v, "120s"); code != 0 {
		t.Fatalf("the save of %s: exit %d", v.name, code)
	}
}

// elsewhere does something on another server: the program of this one does not
// run meanwhile, and its set-up is away.
func (h *hosted) elsewhere(t *testing.T, do func()) {
	t.Helper()
	h.m.kill(t)
	h.remove(t, hostSetupFile)
	do()
	h.write(t, hostSetupFile, h.setup)
	h.start(t)
}

func (h *hosted) restore(seen uint64, shown layout.Head) map[string]any {
	c := h.first(seen)
	delete(c, "at")
	c["restore"] = map[string]any{"at": shown.Gen, "history": shown.History(), "from": shown.Holder, "fenced": "off"}
	return c
}

// requireRestored: a serves as number n what shown had at its last save, and
// there was one restore.
// What was written after that save is gone, unless the old server came back on
// its own copy and saved that too.
func (h *hosted) requireRestored(t *testing.T, a hostAnswer, n uint64, shown layout.Head, kept []byte, alsoSaved ...[]byte) aRun {
	t.Helper()
	after := make([]byte, 4096)
	if len(alsoSaved) == 1 {
		after = alsoSaved[0]
	}
	r := h.requireServes(t, a, n)
	h.requireOneRestore(t, shown)
	h.requireNoPosition(t)
	h.requireBlocks(t, a.Address, map[uint64][]byte{keptBlock: kept, lostBlock: after})
	return r
}

func (h *hosted) requireOneRestore(t *testing.T, shown layout.Head) {
	t.Helper()
	if now := h.record(t); now.State != layout.StateLive || now.Holder != h.holder(t)+"/r1" || now.History() != shown.History()+1 || now.Position < shown.Position {
		t.Errorf("the record is %s, held by %q, history %d, position %d; want live, %s/r1, history %d, no older position than %d",
			layout.StateName(now.State), now.Holder, now.History(), now.Position, h.holder(t), shown.History()+1, shown.Position)
	}
}

func (h *hosted) requireBlocks(t *testing.T, address string, want map[uint64][]byte) {
	t.Helper()
	c, err := dialNVMeErr(address, plannedHandoffNQN)
	if err != nil {
		t.Fatalf("the volume does not serve: %v", err)
	}
	defer c.close()
	for lba, b := range want {
		if got := c.read(t, lba, len(b)); !bytes.Equal(got, b) {
			t.Errorf("block %d reads %q...; want %q...", lba, got[:16], b[:16])
		}
	}
}

// requireNoPosition: neither the wish nor a start by the program itself, which
// is one without a call, has the position.
func (h *hosted) requireNoPosition(t *testing.T) {
	t.Helper()
	b, err := os.ReadFile(h.file())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "restore") || strings.Contains(string(b), "fenced") {
		t.Errorf("the wish keeps the restore: %s", b)
	}
}

// requireOlderThanTheRecord: a volume that is new here is not taken with a restore
// that names an older record; the answer shows the record of now.
func (h *hosted) requireOlderThanTheRecord(t *testing.T, call map[string]any) {
	t.Helper()
	a, now := h.requireNotTaken(t, call, "not_at_restore"), h.record(t)
	for _, want := range []string{fmt.Sprintf("generation %d", now.Gen), fmt.Sprintf("history %d", now.History()), now.Holder, "an earlier restore can still land"} {
		if !strings.Contains(a.Detail, want) {
			t.Errorf("the refusal does not say %q: %s", want, a.Detail)
		}
	}
}

func (h *hosted) requireMoved(t *testing.T, a hostAnswer, n uint64, shown layout.Head, record []byte) {
	t.Helper()
	now := h.record(t)
	if !strings.Contains(a.Detail, "an earlier restore can still land") || strings.Contains(strings.ToLower(a.Detail), "nothing was restored") {
		t.Errorf("the answer is %q; want that an earlier restore can still land, and no word that nothing was restored", a.Detail)
	}
	if a.Outcome != "down" || a.Reason != "not_at_restore" || a.N != n {
		t.Fatalf("a restore of a record that moved: %+v; want down, not_at_restore, number %d", a, n)
	}
	for _, want := range []string{fmt.Sprintf("generation %d", now.Gen), fmt.Sprintf("history %d", now.History()), now.Holder, "send stop here"} {
		if !strings.Contains(a.Detail, want) {
			t.Errorf("the refusal does not say %q: %s", want, a.Detail)
		}
	}
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Error("the refused restore changed the record")
	}
	h.requireNothing(t, a.Address, "after the refused restore")
	h.requireOneTry(t, n)
}

// requireNoNewCall: the new program has looked at the volume, says that it is
// down or stopped, and has started and stopped nothing since was.
func (h *hosted) requireNoNewCall(t *testing.T, was int) {
	t.Helper()
	poll(t, 30*time.Second, "the new program does not say what the volume is", func() bool {
		s := h.volume(t).State
		return s == "down" || s == "stopped"
	})
	if err := waits.Absent(t.Context(), "a start or a stop by the program", waits.MaxAbsent, func() bool { return h.starts(t) != was }); err != nil {
		t.Error(err)
	}
}

// requireOneTry: the call made one try, and the program makes none of its own,
// also a new one that looks at everything at once.
func (h *hosted) requireOneTry(t *testing.T, n uint64) {
	t.Helper()
	was := h.starts(t)
	h.killed(t)
	h.requireNoNewCall(t, was)
	if tries := h.startsOf(t, n); len(tries) != 1 || !strings.Contains(tries[0], " --restore ") {
		t.Errorf("number %d was started %d times: %v; want once, by the call", n, len(tries), tries)
	}
}

// endAll kills the program and the volume's process, as the server's end does.
func (h *hosted) endAll(t *testing.T, n uint64) {
	t.Helper()
	h.m.kill(t)
	r := h.running(t, n)
	gone := watched(t, r)
	if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	poll(t, 30*time.Second, "the process outlives its kill", gone)
}

// held sends the restore and waits until its write of the record is on its way
// and held back.
func (h *hosted) held(t *testing.T, f *faultFiler, shown layout.Head) {
	t.Helper()
	record := h.recordBytes(t)
	f.arm(faultHoldLate, faultHoldLate, faultHoldLate, faultHoldLate)
	c := h.later("start", h.restore(0, shown))
	poll(t, 90*time.Second, "no restore came to the store", func() bool {
		select {
		case a := <-c:
			t.Fatalf("the restore is answered before its write: %+v", a)
		default:
		}
		return len(f.heldRequests()) > 0
	})
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Fatal("the restore landed: it is not held back")
	}
}

// requireLateRefused lets the writes go that were held back: none may land.
func (h *hosted) requireLateRefused(t *testing.T, f *faultFiler) {
	t.Helper()
	was, late := h.record(t), f.releaseHeld()
	if len(late) == 0 {
		t.Fatal("no write was held: the test shows nothing")
	}
	for _, err := range late {
		if err == nil {
			t.Error("the store accepted the first restore after a newer write")
		}
	}
	if now := h.record(t); now.Holder != was.Holder || now.Epoch != was.Epoch || now.History() != was.History() {
		t.Errorf("after the late restore the record is held by %q, epoch %d, history %d; was %q, %d, %d", now.Holder, now.Epoch, now.History(), was.Holder, was.Epoch, was.History())
	}
}

// An empty server takes the volume from its last save.
func TestBlock13Host_ARestoreServesTheLastSave(t *testing.T) {
	w := newWished(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	a := h.call(t, "start", h.restore(0, shown))
	run := h.requireRestored(t, a, 1, shown, keptBytes)
	for _, want := range []string{fmt.Sprintf("generation %d, history %d", shown.Gen, shown.History()), shown.Holder, `the caller said "off"`} {
		if !strings.Contains(a.Detail, want) {
			t.Errorf("the answer does not say %s: %s", want, a.Detail)
		}
	}
	requireNotClaimed(t, a)

	// While it serves, a restore changes nothing and says so.
	for name, other := range map[string]map[string]any{"the same": h.restore(1, shown), "another": h.restore(1, h.record(t))} {
		record := h.recordBytes(t)
		b := h.call(t, "start", other)
		if b.Outcome != "serving" || b.N != 1 || !strings.Contains(b.Detail, "this call restored nothing") {
			t.Errorf("%s restore while the volume serves: %+v; want serving, number 1, that this call restored nothing", name, b)
		}
		h.requireSameRun(t, run)
		if !bytes.Equal(h.recordBytes(t), record) {
			t.Errorf("%s restore while the volume serves changed the record", name)
		}
	}
	h.requireRefused(t, "start", h.restore(0, shown), "another_number")
}

// The server fails when its copy is made and the write is on its way. By
// itself the program restores nothing. The same call goes on in the same copy.
func TestBlock13Host_ARestoreThatBrokeIsSentAgain(t *testing.T) {
	w, f := newWishedWithFaults(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	h.held(t, f, shown)
	h.endAll(t, 1)
	copyWas := inodeOf(t, h.copyFile())
	record := h.recordBytes(t)
	f.arm()
	h.reboot(t, nil)
	h.down(t, "needs_new_start_call")
	h.requireNothing(t, "", "after the reboot")
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Fatal("the record changed without a call")
	}
	h.requireNoPosition(t)
	a := h.call(t, "start", h.restore(1, shown))
	run := h.requireRestored(t, a, 2, shown, keptBytes)
	if inodeOf(t, h.copyFile()) != copyWas {
		t.Error("the second call made another copy")
	}
	h.requireLateRefused(t, f)
	h.requireSameRun(t, run)
}

// The copy has its file and not yet the position of the last save when the
// server fails. The same call goes on in it.
func TestBlock13Host_ARestoreWhoseCopyWasNotReady(t *testing.T) {
	w, f := newWishedWithFaults(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	at, goOn := make(chan struct{}, 1), make(chan struct{})
	t.Cleanup(func() { close(goOn) })
	f.setAtRead(func(int) { // the copy is made ready with what the first reading after its file shows
		if _, err := os.Lstat(h.copyFile()); err == nil {
			select {
			case at <- struct{}{}:
			default:
			}
			<-goOn
		}
	})
	_ = h.later("start", h.restore(0, shown))
	select {
	case <-at:
	case <-time.After(90 * time.Second):
		t.Fatal("the record was never read after the copy had its file; the calls: " + h.calls(t))
	}
	h.endAll(t, 1)
	copyWas := inodeOf(t, h.copyFile())
	f.setAtRead(nil)
	if h.record(t).History() != shown.History() {
		t.Fatal("the restore landed: this is not the case of the test")
	}
	h.reboot(t, nil)
	h.down(t, "needs_new_start_call")
	h.requireRestored(t, h.call(t, "start", h.restore(1, shown)), 2, shown, keptBytes)
	if inodeOf(t, h.copyFile()) != copyWas {
		t.Error("the second call made another copy")
	}
}

// The write of the first call is on its way when a call names a newer
// position, which the record does not have. That one is refused, and it does not
// show that the first can no longer land: it does. The program does not take the
// place of either call.
func TestBlock13Host_AnotherRestoreWhileTheFirstIsOnItsWay(t *testing.T) {
	w, f := newWishedWithFaults(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	h.held(t, f, shown)
	h.endAll(t, 1)
	f.arm()
	h.reboot(t, nil)
	h.down(t, "needs_new_start_call")
	other := h.restore(1, shown)
	other["restore"].(map[string]any)["at"] = shown.Gen + 1
	record := h.recordBytes(t)
	a := h.call(t, "start", other)
	h.requireMoved(t, a, 2, shown, record)
	landed := false
	for _, err := range f.releaseHeld() {
		landed = landed || err == nil
	}
	if !landed {
		t.Fatal("the first restore did not land: the test shows nothing")
	}
	h.requireOneRestore(t, shown)
	h.requireOneTry(t, 2)
	h.requireNothing(t, a.Address, "after the late restore")
	h.requireRestored(t, h.call(t, "start", h.again(2)), 3, shown, keptBytes)
}

func (h *hosted) copyFile() string {
	return filepath.Join(h.w.d.root(), h.id.String(), h.name+".bin")
}

// The write lands and nobody hears of it. The program opens the copy
// by itself. A second person sends the same restore later: what was written
// since the first one stays.
func TestBlock13Host_ARestoreIsDoneOnce(t *testing.T) {
	w, f := newWishedWithFaults(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	f.arm(faultApplyLoseReply)
	c := h.later("start", h.restore(0, shown))
	poll(t, 90*time.Second, "the restore did not land", func() bool {
		select {
		case a := <-c:
			t.Fatalf("the restore is answered before it landed: %+v", a)
		default:
		}
		return h.record(t).History() == shown.History()+1
	})
	h.endAll(t, 1)
	h.reboot(t, nil)
	var v hostVolume
	poll(t, 2*time.Minute, "the volume did not come back by itself", func() bool { v = h.volume(t); return v.State == "serving" })
	h.requireRestored(t, hostAnswer{Outcome: "serving", N: 1, Want: "run", Address: v.Address}, 1, shown, keptBytes)
	if tries := h.startsOf(t, 1); strings.Contains(tries[len(tries)-1], "restore") {
		t.Errorf("the program sent the restore itself: %s", tries[len(tries)-1])
	}

	since := fill("since it is here")
	g, err := dialNVMeErr(v.Address, plannedHandoffNQN)
	if err != nil {
		t.Fatal(err)
	}
	g.write(t, keptBlock, since)
	g.flush(t)
	g.close()
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, v.Address)
	h.requireRefused(t, "start", h.restore(0, shown), "another_number")
	a := h.call(t, "start", h.restore(2, shown))
	h.requireServes(t, a, 3)
	h.requireOneRestore(t, shown)
	h.requireBlocks(t, a.Address, map[uint64][]byte{keptBlock: since})
	requireNotClaimed(t, a)

	// Another request, which was never carried out, finds the same copy: the
	// volume's process knows it by the history and not by all that is asked. It
	// serves what is here, and the answer does not say that it is what was named.
	since = fill("once more now !!")
	if g, err = dialNVMeErr(a.Address, plannedHandoffNQN); err != nil {
		t.Fatal(err)
	}
	g.write(t, keptBlock, since)
	g.flush(t)
	g.close()
	h.requireStopped(t, h.call(t, "stop", h.seen(3)), 4, a.Address)
	other := h.restore(4, shown)
	named := other["restore"].(map[string]any)
	named["at"], named["from"] = shown.Gen-1, "nobody/r1"
	a = h.call(t, "start", other)
	h.requireServes(t, a, 5)
	h.requireOneRestore(t, shown)
	h.requireBlocks(t, a.Address, map[uint64][]byte{keptBlock: since})
	requireNotClaimed(t, a)
}

// requireNotClaimed: the answer of a restore call that serves says what is
// known: the copy on this disk serves. Whether this call made it is in the record.
func requireNotClaimed(t *testing.T, a hostAnswer) {
	t.Helper()
	if !strings.Contains(a.Detail, "Whether this call restored it is not known") || !strings.Contains(a.Detail, "history") {
		t.Errorf("the answer does not say that it is not known whether this call restored the copy, and that the record's history shows it: %s", a.Detail)
	}
}

// The write is held back, the volume is stopped, and then the write lands.
// There is no way to call a restore back: nothing serves, and the record is ours.
func TestBlock13Host_ARestoreThatLandsAfterTheStop(t *testing.T) {
	w, f := newWishedWithFaults(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	h.held(t, f, shown)
	record := h.recordBytes(t)
	h.killed(t)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, "")
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Fatal("the restore landed before the stop was answered: this is not the case of the test")
	}
	f.arm()
	landed := false
	for _, err := range f.releaseHeld() {
		landed = landed || err == nil
	}
	if !landed {
		t.Fatal("the late restore did not land: the test shows nothing")
	}
	h.requireOneRestore(t, shown)
	starts := h.starts(t)
	h.killed(t) // a new program looks at everything at once
	h.requireNoNewCall(t, starts)
	if v := h.volume(t); v.State != "stopped" || v.N != 2 || v.Want != "stopped" {
		t.Errorf("list shows %+v; want stopped, number 2", v)
	}
	h.requireNothing(t, "", "after the late restore")
	if h.starts(t) != starts {
		t.Errorf("the program did something about the late restore: %s", h.calls(t))
	}
	h.requireRestored(t, h.call(t, "start", h.again(2)), 3, shown, keptBytes)
}

// Somebody else was first, after the program had read the record. The call is
// refused for good and shows the record of now; a new call that names it is another restore.
func TestBlock13Host_ARestoreOfARecordThatMoved(t *testing.T) {
	newer := fill("saved once more!")
	type case6 struct {
		first     func(t *testing.T, h *hosted, shown layout.Head)
		alsoSaved [][]byte
	}
	for name, c := range map[string]case6{
		"the old server came back": {func(t *testing.T, h *hosted, shown layout.Head) {
			v := oldServer(t, h.w, "old-server-again")
			h.w.serveAndSave(t, v, newer)
			v.kill(t)
		}, [][]byte{lostBytes}},
		"another server restored it": {func(t *testing.T, h *hosted, shown layout.Head) {
			root := filepath.Join(h.w.p.h.dir, "third-server")
			if err := os.MkdirAll(root, 0o700); err != nil {
				t.Fatal(err)
			}
			v := h.w.p.h.start(t, "third-server", h.w.p.h.volume, slices.Concat(h.w.p.restoreArgs("s8", root, h.w.p.locks, h.w.a,
				fmt.Sprintf("%s,%d,%d", h.id, shown.Gen, shown.History()), shown.Holder, "off"), scheduleOff)...)
			h.w.serveAndSave(t, v, newer)
			v.kill(t)
		}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWished(t)
			shown := holderGone(t, w)
			h := newHosted(t, w, true)
			h.at(t, "hold", startOf(h.id, 1)) // the program has read the record by then
			call := h.later("start", h.restore(0, shown))
			h.waitHeld(t)
			h.remove(t, hostSetupFile) // the other server has none
			c.first(t, h, shown)
			h.write(t, hostSetupFile, h.setup)
			record := h.recordBytes(t)
			h.letGo(t)
			h.requireMoved(t, answered(t, call, 3*time.Minute, "a restore whose record moved"), 1, shown, record)
			if files := h.w.files(t); slices.Contains(files, "volumes/"+h.id.String()) {
				t.Errorf("the refused restore left a copy: %v", files)
			}
			h.requireRefused(t, "start", h.again(1), "no_copy_here")
			now := h.record(t)
			a := h.call(t, "start", h.restore(1, now))
			h.requireRestored(t, a, 2, now, newer, c.alsoSaved...)
		})
	}
}

// The disk has a copy that has served. It is older than the record and is
// never used again; this version cannot take it away.
func TestBlock13Host_ARestoreWhereAnOldCopyIs(t *testing.T) {
	w := newWished(t)
	h := newHosted(t, w, true)
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.elsewhere(t, func() {
		was := h.record(t)
		v := w.p.h.start(t, "next-server", w.p.h.volume, slices.Concat(w.p.restoreArgs("s9", w.p.base, w.p.locks, w.a,
			fmt.Sprintf("%s,%d,%d", h.id, was.Gen, was.History()), was.Holder, "off"), scheduleOff)...)
		w.serveAndSave(t, v, keptBytes)
		v.kill(t)
	})
	shown, record := h.record(t), h.recordBytes(t)
	b := h.call(t, "start", h.restore(2, shown))
	if b.Outcome != "down" || b.Reason != "old_copy_here" || b.N != 3 || !strings.Contains(b.Detail, "Another server, or another disk without a copy") {
		t.Errorf("a restore on a used copy: %+v; want down, old_copy_here, number 3, and that another server can take the volume", b)
	}
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Error("the refused restore changed the record")
	}
	h.requireNothing(t, b.Address, "after the refused restore")
	h.requireOneTry(t, 3)
}

// The first restore broke and left an empty copy here; then the old server
// came back and saved once more. The next restore uses that copy, at the newer
// position, and the first one can never land.
func TestBlock13Host_ARestoreInTheCopyOfABrokenOne(t *testing.T) {
	w, f := newWishedWithFaults(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	h.held(t, f, shown)
	h.endAll(t, 1)
	copyWas := inodeOf(t, h.copyFile())
	f.arm()
	newer := fill("saved once more!")
	h.reboot(t, func() {
		h.remove(t, hostSetupFile)
		v := oldServer(t, w, "old-server-again")
		w.serveAndSave(t, v, newer)
		v.kill(t)
		h.write(t, hostSetupFile, h.setup)
	})
	h.down(t, "needs_new_start_call")
	now := h.record(t)
	if now.Position <= shown.Position {
		t.Fatalf("the record's position did not move: %d, was %d", now.Position, shown.Position)
	}
	a := h.call(t, "start", h.restore(1, now))
	h.requireRestored(t, a, 2, now, newer, lostBytes)
	if inodeOf(t, h.copyFile()) != copyWas {
		t.Error("the restore made another copy")
	}
	h.requireLateRefused(t, f)
}

// The store is away from the first try of the process on, and the program dies. When the store
// is back nobody restores without a call.
func TestBlock13Host_TheStoreIsAwayDuringARestore(t *testing.T) {
	w, f := newWishedWithFaults(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	h.at(t, "hold", startOf(h.id, 1)) // the program has read the size in the record by then
	c := h.later("start", h.restore(0, shown))
	h.waitHeld(t)
	f.setHoldReads(true)
	h.letGo(t)
	if a := answered(t, c, 3*time.Minute, "a restore whose store stays away"); a.Outcome != "at_work" || a.N != 1 || a.Want != "run" {
		t.Fatalf("a restore whose store stays away: %+v; want at_work, number 1, run", a)
	}
	// The last try of the call may still be at work and may restore. The program
	// starts the unit again only after that one has ended, and without the restore.
	byTheCall := len(h.startsOf(t, 1))
	poll(t, 2*time.Minute, "the program made no try of its own", func() bool {
		own := h.startsOf(t, 1)[byTheCall:]
		if len(own) > 0 && strings.Contains(own[0], " --restore ") {
			t.Fatalf("the program sent the restore by itself: %s", own[0])
		}
		return len(own) > 0
	})
	h.killed(t)
	f.setHoldReads(false)
	record := h.recordBytes(t)
	if h.record(t).History() != shown.History() {
		t.Fatal("the restore landed while the store was away: this is not the case of the test")
	}
	h.down(t, "needs_new_start_call")
	h.requireNothing(t, "", "after the store came back")
	if !bytes.Equal(h.recordBytes(t), record) {
		t.Fatal("the record changed without a call")
	}
	h.requireRestored(t, h.call(t, "start", h.restore(1, shown)), 2, shown, keptBytes)
}

// What a call has to say, and a process that did not close its store.
// Both are refused before anything is written.
func TestBlock13Host_ARestoreThatIsNotStarted(t *testing.T) {
	w := newWished(t)
	shown := holderGone(t, w)
	h := newHosted(t, w, true)
	for name, change := range map[string]func(c, r map[string]any){
		"no word about the old server": func(c, r map[string]any) { delete(r, "fenced") },
		"links":                        func(c, r map[string]any) { r["fenced"] = "links" },
		"no history":                   func(c, r map[string]any) { delete(r, "history") },
		"no generation":                func(c, r map[string]any) { delete(r, "at") },
		"no old server":                func(c, r map[string]any) { delete(r, "from") },
		"with at":                      func(c, r map[string]any) { c["at"] = 1 },
		"with again":                   func(c, r map[string]any) { c["again"] = true },
	} {
		c := h.restore(0, shown)
		change(c, c["restore"].(map[string]any))
		a, err := h.tryCall("start", c)
		if err != nil || a.code != 400 || a.Outcome != "refused" || a.Reason != "not_understood" {
			t.Errorf("%s: %+v (%v); want 400, refused, not_understood", name, a, err)
		}
	}
	guard := filepath.Join(guardPlace, h.id.String())
	if err := os.WriteFile(guard, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	h.requireRefused(t, "start", h.restore(0, shown), "unclean_end")
	if _, err := os.Lstat(h.file()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a refused call wrote a wish: %v", err)
	}
	if err := os.Remove(guard); err != nil {
		t.Fatal(err)
	}
	h.requireRestored(t, h.call(t, "start", h.restore(0, shown)), 1, shown, keptBytes)
}

// The right of before the restore lets nobody in, and a machine's memory
// that was kept with it is not woken. A new attach works.
func TestBlock13Host_ARestoreEndsTheRightOfBefore(t *testing.T) {
	w := newWished(t)
	p := &attachProc{namedProc: w.p}
	v := p.up(t, "old-server", w.a, w.p.args("s9", w.p.base, w.a, slices.Concat(scheduleOff, p.attachFlag(t))...))
	old := p.mustAttach(t, w.a, "none", "vm-1")
	c := old.mustDial(t, w.a)
	c.write(t, keptBlock, keptBytes)
	c.flush(t)
	c.close()
	if code := w.cut(t, v, "120s"); code != 0 {
		t.Fatalf("the save of the old server: exit %d", code)
	}
	v.kill(t)
	shown := w.p.record(t)

	h := newHosted(t, w, true)
	call := h.restore(0, shown)
	call["args"] = append(slices.Clone(theirs), "--attach-rights")
	a := h.call(t, "start", call)
	if a.Outcome != "serving" || a.N != 1 {
		t.Fatalf("the restore: %+v; want serving, number 1", a)
	}
	h.requireOneRestore(t, shown)
	before := hostAnswer{Right: old.Right, HostNQN: old.HostNQN, HostID: old.HostID, DHCHAPSecret: old.DHCHAPSecret, Address: a.Address}
	before.mustNotDial(t, "after the restore")
	requireNo(t, "a wake with the right of before", h.call(t, "wake", h.wakeCall(1, old.Right)), "not_done", "right_mismatch")
	b := h.attached(t, "attach", h.attachCall(1, "none"))
	c = b.mustDial(t)
	defer c.close()
	if !bytes.Equal(c.read(t, keptBlock, 4096), keptBytes) {
		t.Error("the new host does not read the last save")
	}
	before.mustNotDial(t, "after the new attach")
}
