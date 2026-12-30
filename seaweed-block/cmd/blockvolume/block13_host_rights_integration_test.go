//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// ATTACH, SAVE AND WAKE THROUGH THE PROGRAM. It checks that a call is for the run
// that is there, passes it to the volume's process once, waits 30 s at most and
// passes the answer back. It keeps nothing of it.
//
//	POST /attach {volume, seen, expect, host}   "attached": right, hostNQN, hostID, address
//	POST /save   {volume, seen, right}          "saved": right
//	POST /wake   {volume, seen, right, host}    "woken": as attached
//	"refused": nothing was sent. "not_done": the process said no; the reason is
//	its code. "not_known": there was no answer.

const answerLimit = 30 * time.Second // of the volume's process

// upWithRights starts the new volume with --attach-rights.
func (h *hosted) upWithRights(t *testing.T) hostAnswer {
	t.Helper()
	c := h.first(0)
	c["args"] = append(slices.Clone(theirs), "--attach-rights")
	a := h.call(t, "start", c)
	if a.Outcome != "serving" || a.N != 1 {
		t.Fatalf("the start: %+v; want serving, number 1", a)
	}
	return a
}

func (h *hosted) attachCall(seen uint64, expect string) map[string]any {
	return map[string]any{"volume": h.id.String(), "seen": seen, "expect": expect, "host": "vm-1"}
}

func (h *hosted) saveCall(seen uint64, right string) map[string]any {
	return map[string]any{"volume": h.id.String(), "seen": seen, "right": right}
}

func (h *hosted) wakeCall(seen uint64, right string) map[string]any {
	c := h.saveCall(seen, right)
	c["host"] = "vm-1"
	return c
}

// attached is an attach or a wake that has to be done.
func (h *hosted) attached(t *testing.T, name string, args map[string]any) hostAnswer {
	t.Helper()
	a := h.call(t, name, args)
	h.requireAttached(t, name, a)
	return a
}

func (h *hosted) requireAttached(t *testing.T, name string, a hostAnswer) {
	t.Helper()
	want := map[string]string{"attach": "attached", "wake": "woken"}[name]
	if a.Outcome != want || a.Right == "" || a.HostNQN == "" || a.HostID == "" || a.Address == "" {
		t.Fatalf("%s: outcome %q, reason %q, right %q, address %q; want %s with all that a host logs in with", name, a.Outcome, a.Reason, a.Right, a.Address, want)
	}
}

func (h *hosted) saved(t *testing.T, seen uint64, right string) {
	t.Helper()
	if a := h.call(t, "save", h.saveCall(seen, right)); a.Outcome != "saved" || a.Right != right {
		t.Fatalf("save: %+v; want saved, right %s", a, right)
	}
}

func requireNo(t *testing.T, what string, a hostAnswer, outcome, reason string) {
	t.Helper()
	if a.Outcome != outcome || a.Reason != reason || a.HostNQN != "" || a.HostID != "" || a.DHCHAPSecret != "" {
		t.Errorf("%s: outcome %q, reason %q (%s), a host's name: %t; want %s, %s and no name", what, a.Outcome, a.Reason, a.Detail, a.HostNQN+a.HostID+a.DHCHAPSecret != "", outcome, reason)
	}
}

func (a hostAnswer) dial(t *testing.T) (*nvmeInitiator, error) {
	t.Helper()
	return attachHost{Right: a.Right, HostNQN: a.HostNQN, HostID: a.HostID, DHCHAPSecret: a.DHCHAPSecret}.dial(t, bvAddrs{nvme: a.Address})
}

func (a hostAnswer) mustDial(t *testing.T) *nvmeInitiator {
	t.Helper()
	c, err := a.dial(t)
	if err != nil {
		t.Fatalf("the login with right %s: %v", a.Right, err)
	}
	return c
}

func (a hostAnswer) mustNotDial(t *testing.T, when string) {
	t.Helper()
	c, err := a.dial(t)
	if err == nil {
		c.close()
		t.Errorf("%s: the host of right %s got in", when, a.Right)
	} else if !strings.Contains(err.Error(), "status 0x8") {
		t.Errorf("%s: the host of right %s: %v; want a refusal that says not to try again", when, a.Right, err)
	}
}

// shows waits until list has the volume serving with this right and door.
func (h *hosted) shows(t *testing.T, within time.Duration, right, door string) {
	t.Helper()
	var v hostVolume
	defer func() {
		if t.Failed() {
			t.Logf("list shows state %q, right %q, door %q", v.State, v.Right, v.Door)
		}
	}()
	poll(t, within, fmt.Sprintf("list never shows right %q with the door %q", right, door), func() bool {
		v = h.volume(t)
		return v.State == "serving" && v.Right == right && v.Door == door
	})
}

// marks are blocks all over the volume, each with its own number in it.
func marks(tag string) map[uint64][]byte {
	m := map[uint64][]byte{}
	for i := range uint64(64) {
		m[i*997] = fill(fmt.Sprintf("%.2s-%05d", tag, i))
	}
	return m
}

func writeAll(t *testing.T, c *nvmeInitiator, m map[uint64][]byte) {
	t.Helper()
	for lba, b := range m {
		c.write(t, lba, b)
	}
}

func requireAll(t *testing.T, c *nvmeInitiator, m map[uint64][]byte) {
	t.Helper()
	for lba, b := range m {
		if !bytes.Equal(c.read(t, lba, len(b)), b) {
			t.Fatalf("block %d is not the one of the save", lba)
		}
	}
}

// inCall: a thread of the process is in this kernel call now.
func inCall(pid int, numbers ...int) bool {
	threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/syscall", pid))
	for _, file := range threads {
		b, _ := os.ReadFile(file)
		if f := strings.Fields(string(b)); len(f) > 0 {
			if n, err := strconv.Atoi(f[0]); err == nil && slices.Contains(numbers, n) {
				return true
			}
		}
	}
	return false
}

// heldSync holds every sync of the volume's process until the tracer is killed.
func (h *hosted) heldSync(t *testing.T, r aRun) (tracer *daemon) {
	t.Helper()
	return h.injectIn(t, r.pid, syncs, fmt.Sprintf("delay_enter=%d", (5*time.Minute).Microseconds()), "")
}

// Only the host that the answer names gets in, and a call that is not for
// this run or not for this right changes nothing.
func TestBlock13Host_AttachLetsOneHostIn(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	h.shows(t, 30*time.Second, "none", "closed")
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	c := a.mustDial(t)
	defer c.close()
	h.shows(t, 30*time.Second, a.Right, "open")
	stranger := a
	stranger.HostNQN, stranger.HostID = "nqn.2014-08.org.nvmexpress:uuid:00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000001"
	stranger.mustNotDial(t, "a stranger")

	requireNo(t, "an attach that has seen another number", h.call(t, "attach", h.attachCall(2, a.Right)), "refused", "another_number")
	requireNo(t, "an attach that expects another right", h.call(t, "attach", h.attachCall(1, "none")), "not_done", "right_mismatch")
	c.write(t, 5, fill("the first host stays"[:8]))
	h.shows(t, 30*time.Second, a.Right, "open")

	b := h.attached(t, "attach", h.attachCall(1, a.Right))
	if b.Right == a.Right || b.HostNQN == a.HostNQN || b.HostID == a.HostID {
		t.Errorf("the second attach gives the right %s and the same name: %t", b.Right, b.HostNQN == a.HostNQN)
	}
	a.mustNotDial(t, "after the second attach")
	c2 := b.mustDial(t)
	defer c2.close()
	if !bytes.Equal(c2.read(t, 5, 4096), fill("the first host stays"[:8])) {
		t.Error("the second host does not read what the first one wrote")
	}
}

// After a save nobody writes; the wake gives the blocks of the save, once.
func TestBlock13Host_SaveAndWake(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	c, m := a.mustDial(t), marks("saved")
	writeAll(t, c, m)
	requireNo(t, "a wake of a right that is not saved", h.call(t, "wake", h.wakeCall(1, a.Right)), "not_done", "not_saved")
	requireNo(t, "a save that has seen another number", h.call(t, "save", h.saveCall(2, a.Right)), "refused", "another_number")
	c.write(t, 7, fill("goes on!")) // neither has changed anything
	m[7] = fill("goes on!")
	h.saved(t, 1, a.Right)
	if err := c.tryWrite(9, fill("too late")); err == nil {
		t.Error("the host wrote after the save")
	}
	c.close()
	a.mustNotDial(t, "after the save")
	h.shows(t, 30*time.Second, a.Right, "saved")
	h.requireWish(t, 1, "run") // there is no third word
	again := h.call(t, "save", h.saveCall(1, a.Right))
	requireNo(t, "the same save again", again, "not_done", "right_not_alive")
	if again.Again {
		t.Error("a save that is refused for good says that it may be sent again")
	}

	b := h.attached(t, "wake", h.wakeCall(1, a.Right))
	c2 := b.mustDial(t)
	defer c2.close()
	requireAll(t, c2, m)
	if bytes.Equal(c2.read(t, 9, 4096), fill("too late")) {
		t.Error("the late write is there")
	}
	h.shows(t, 30*time.Second, b.Right, "open")
	requireNo(t, "a second wake with the same right", h.call(t, "wake", h.wakeCall(1, a.Right)), "not_done", "right_mismatch")
	requireAll(t, c2, m) // and the woken host goes on
}

// A save ends with its process, but for one stop and start in the same boot: the
// process leaves a note, and the save can be woken. The wake has seen the number of
// the run that is there now, so only the right can refuse it.
func TestBlock13Host_NoWakeAfterTheProcessEnded(t *testing.T) {
	for _, e := range []struct {
		name string
		n    uint64 // of the next run
		door string // that it has
		ends func(t *testing.T, h *hosted)
	}{
		{"a stop and a start", 3, "saved", func(t *testing.T, h *hosted) {
			if a := h.call(t, "stop", h.seen(1)); a.Outcome != "stopped" || a.N != 2 {
				t.Fatalf("the stop: %+v", a)
			}
			requireNo(t, "a wake while it is stopped", h.call(t, "wake", h.wakeCall(2, "none")), "refused", "not_serving")
			if a := h.call(t, "start", h.again(2)); a.Outcome != "serving" || a.N != 3 {
				t.Fatalf("the start: %+v", a)
			}
		}},
		{"a kill and a reboot", 1, "ended", func(t *testing.T, h *hosted) {
			r := h.running(t, 1)
			gone := watched(t, r)
			if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			poll(t, 30*time.Second, "the process outlives its kill", gone)
			h.reboot(t, nil)
		}},
		{"a reboot", 1, "ended", func(t *testing.T, h *hosted) { h.reboot(t, nil) }},
	} {
		t.Run(e.name, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			h.upWithRights(t)
			a := h.attached(t, "attach", h.attachCall(1, "none"))
			c := a.mustDial(t)
			c.write(t, 3, fill("written!"))
			c.flush(t)
			h.saved(t, 1, a.Right)
			c.close()
			e.ends(t, h)
			h.shows(t, 2*time.Minute, a.Right, e.door)
			var b hostAnswer
			if e.door == "saved" {
				b = h.attached(t, "wake", h.wakeCall(e.n, a.Right))
			} else {
				requireNo(t, "a wake", h.call(t, "wake", h.wakeCall(e.n, a.Right)), "not_done", "not_saved")
				b = h.attached(t, "attach", h.attachCall(e.n, a.Right)) // it boots
			}
			c2 := b.mustDial(t)
			defer c2.close()
			if !bytes.Equal(c2.read(t, 3, 4096), fill("written!")) {
				t.Error("what was written before the save is not there")
			}
		})
	}
}

// The disk does not answer the sync of a save. The caller hears that nobody
// knows, in 30 s; list and the other volumes do not wait, and the calls of this
// volume wait for their turn.
func TestBlock13Host_ASaveWhoseDiskDoesNotAnswer(t *testing.T) {
	held := func(t *testing.T) (h, other *hosted, a, b hostAnswer, m map[uint64][]byte, tracer *daemon) {
		h = newHosted(t, newWished(t), true)
		other = h.beside(t, "n2")
		h.upWithRights(t)
		other.upWithRights(t)
		a, b = h.attached(t, "attach", h.attachCall(1, "none")), other.attached(t, "attach", other.attachCall(1, "none"))
		c := a.mustDial(t)
		m = marks("held")
		writeAll(t, c, m)
		t.Cleanup(c.close)
		h.shows(t, 30*time.Second, a.Right, "open")
		return h, other, a, b, m, h.heldSync(t, h.running(t, 1))
	}
	lost := func(t *testing.T, c chan hostAnswer, began time.Time) {
		t.Helper()
		requireNo(t, "a save without an answer", answered(t, c, 2*answerLimit, "the save"), "not_known", "save_not_answered")
		if took := time.Since(began); took < answerLimit-2*time.Second || took > answerLimit+10*time.Second {
			t.Errorf("the save was answered after %s; want about %s", took, answerLimit)
		}
	}
	t.Run("and answers late", func(t *testing.T) {
		h, other, a, b, m, tracer := held(t)
		began := time.Now()
		c := h.later("save", h.saveCall(1, a.Right))
		h.processShows(t, a.Right, "closed") // the save is at its sync
		h.statusHangs(t)
		h.processShows(t, a.Right, "closed")
		second := h.later("save", h.saveCall(1, a.Right))
		asked := time.Now()
		if _, err := h.list(); err != nil || time.Since(asked) > 2*time.Second {
			t.Errorf("list took %s: %v", time.Since(asked), err)
		}
		other.saved(t, 1, b.Right)
		if took := time.Since(began); took > answerLimit-5*time.Second {
			t.Fatalf("the other volume's save was done after %s: it waited, or the test was too slow to tell", took)
		}
		lost(t, c, began)
		// It waited for its turn behind the first, so its caller waits longer than
		// one limit. The process has not let go: nothing was changed by it.
		s := answered(t, second, 2*answerLimit, "the second save")
		requireNo(t, "a second save meanwhile", s, "not_done", "attach_busy")
		if !s.Again {
			t.Error("attach_busy does not say that the call may be sent again")
		}
		if v := h.volume(t); v.State != "serving" || v.Door == "saved" {
			t.Errorf("list shows %+v while the sync is held; want serving and not saved", v)
		}
		tracer.kill(t)
		h.shows(t, 60*time.Second, a.Right, "saved") // for the eye: only an answered save is woken
		c2 := h.attached(t, "attach", h.attachCall(1, a.Right)).mustDial(t)
		defer c2.close()
		requireAll(t, c2, m)
	})
	t.Run("and the volume is stopped", func(t *testing.T) {
		h, _, a, _, _, tracer := held(t)
		began := time.Now()
		c := h.later("save", h.saveCall(1, a.Right))
		h.processShows(t, a.Right, "closed")
		h.statusHangs(t)
		gone := watched(t, h.running(t, 1))
		stop := h.later("stop", h.seen(1))
		lost(t, c, began)
		s := answered(t, stop, 2*time.Minute, "the stop after the save")
		tracer.kill(t)
		if s.Outcome == "at_work" { // the process hung longer than one call waits
			s = h.call(t, "stop", h.seen(s.N))
		}
		if s.Outcome != "stopped" || s.N != 2 || !gone() {
			t.Errorf("the stop: %+v, the process is gone: %t; want stopped, number 2", s, gone())
		}
	})
	t.Run("a process that does not answer the question for its door", func(t *testing.T) {
		h := newHosted(t, newWished(t), true)
		other := h.beside(t, "n2")
		h.upWithRights(t)
		other.upWithRights(t)
		h.shows(t, 30*time.Second, "none", "closed")
		other.shows(t, 30*time.Second, "none", "closed")
		r := other.running(t, 1)
		if err := syscall.Kill(r.pid, syscall.SIGSTOP); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = syscall.Kill(r.pid, syscall.SIGCONT) })
		poll(t, 30*time.Second, "list goes on to show the right of a process that does not answer", func() bool { v := other.volume(t); return v.Right == "" && v.Door == "" })
		if v := other.volume(t); v.State != "serving" {
			t.Errorf("without its door the volume is shown as %+v; want serving", v)
		}
		right := "none"
		for range 2 {
			right = h.attached(t, "attach", h.attachCall(1, right)).Right
			h.shows(t, 6*time.Second, right, "open") // two looks and the question's limit of 2 s
		}
	})
}

// A lost answer of an attach: list shows the new right, and an attach that
// expects it goes.
func TestBlock13Host_ALostAnswerOfAnAttach(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	h.shows(t, 30*time.Second, a.Right, "open")
	tracer := h.heldSync(t, h.running(t, 1))
	requireNo(t, "an attach without an answer", answered(t, h.later("attach", h.attachCall(1, a.Right)), 2*answerLimit, "the attach"), "not_known", "attach_not_answered")
	tracer.kill(t)
	var v hostVolume
	poll(t, 60*time.Second, "list never shows the right of the attach whose answer was lost", func() bool {
		v = h.volume(t)
		return v.Right != "" && v.Right != a.Right && v.Door == "open"
	})
	a.mustNotDial(t, "after the attach whose answer was lost")
	requireNo(t, "an attach that expects the right before", h.call(t, "attach", h.attachCall(1, a.Right)), "not_done", "right_mismatch")
	h.attached(t, "attach", h.attachCall(1, v.Right)).mustDial(t).close()
}

// A write of the host has not ended in 5 s: the save has failed for good.
func TestBlock13Host_ASaveWhoseHostStillWrites(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	c := a.mustDial(t)
	defer c.close()
	r := h.running(t, 1)
	tracer := h.injectIn(t, r.pid, "pwrite64", fmt.Sprintf("delay_enter=%d", (2*time.Minute).Microseconds()), "")
	wrote := make(chan error, 1)
	go func() { wrote <- c.tryWrite(3, fill("held....")) }()
	poll(t, 20*time.Second, "the write never came to the disk", func() bool { return inCall(r.pid, unix.SYS_PWRITE64) })
	h.statusHangs(t)
	h.processShows(t, a.Right, "open")
	s := h.call(t, "save", h.saveCall(1, a.Right))
	requireNo(t, "a save over a write that has not ended", s, "not_done", "right_not_alive")
	if s.Again {
		t.Error("the save says that it may be sent again")
	}
	requireNo(t, "a wake after it", h.call(t, "wake", h.wakeCall(1, a.Right)), "not_done", "not_saved")
	b := h.call(t, "attach", h.attachCall(1, a.Right))
	requireNo(t, "an attach while the write is held", b, "not_done", "attach_busy")
	if !b.Again {
		t.Error("attach_busy does not say that the call may be sent again")
	}
	tracer.kill(t)
	poll(t, 60*time.Second, "no attach goes after the write has ended", func() bool {
		b = h.call(t, "attach", h.attachCall(1, a.Right))
		if b.Outcome != "attached" && !b.Again {
			t.Fatalf("the attach may not be sent again: %+v", b)
		}
		return b.Outcome == "attached"
	})
	b.mustDial(t).close()
	<-wrote
}

// The program dies during a save. The next one knows of no save. While the
// disk hangs /status has no answer, so list shows the volume as starting, without
// its door, and nothing is started or ended for that; then what the process says.
func TestBlock13Host_KilledDuringASave(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	first, m := a.mustDial(t), marks("killed")
	defer first.close()
	writeAll(t, first, m)
	run := h.running(t, 1)
	between := h.relayed(t)
	h.shows(t, 60*time.Second, a.Right, "open")
	tracer := h.heldSync(t, run)
	c := h.later("save", h.saveCall(1, a.Right))
	h.processShows(t, a.Right, "closed")
	h.statusHangs(t)
	h.killed(t)
	asked, told := between.asked.Load(), between.answered.Load()
	if s := answered(t, c, 20*time.Second, "the save of a program that was killed"); s.Outcome != "" {
		t.Errorf("a save whose program was killed is answered: %+v", s)
	}
	poll(t, 60*time.Second, "the next program does not ask /status again and again", func() bool { return between.asked.Load() >= asked+4 })
	if n := between.answered.Load(); n != told {
		t.Errorf("/status was answered %d times while the disk hung: the test shows nothing", n-told)
	}
	if v := h.volume(t); v.State != "starting" || v.Right != "" || v.Door != "" {
		t.Errorf("while the disk hangs list shows %+v; want starting, without a door", v)
	}
	h.requireSameRun(t, run)
	h.processShows(t, a.Right, "closed")
	tracer.kill(t)
	h.shows(t, 60*time.Second, a.Right, "saved")
	h.requireSameRun(t, run)
	if calls := between.sent(); len(calls) != 1 || calls[0].path != "/chunk/save" {
		t.Errorf("the calls that came to the process, over the program's death: %+v; want the one save", calls)
	}
	c2 := h.attached(t, "attach", h.attachCall(1, a.Right)).mustDial(t) // the save has no answer: no wake
	defer c2.close()
	requireAll(t, c2, m)
}

// statusOfWish is where the wish says that the volume's process answers; to, if
// it is not "", takes its place. The program does not run then.
func (h *hosted) statusOfWish(t *testing.T, to string) string {
	t.Helper()
	b, err := os.ReadFile(h.file())
	if err != nil {
		t.Fatal(err)
	}
	var wish map[string]any
	if err := json.Unmarshal(b, &wish); err != nil {
		t.Fatal(err)
	}
	args, _ := wish["args"].([]any)
	i := slices.Index(args, any("--status-addr"))
	if i < 0 || i+1 == len(args) {
		t.Fatalf("the wish names no status address: %s", b)
	}
	was, _ := args[i+1].(string)
	if to != "" {
		args[i+1] = to
		if b, err = json.Marshal(wish); err == nil {
			err = rewriteInPlace(h.file(), b)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return was
}

// askProcess asks a volume's process itself for its right.
func askProcess(address string) (s struct{ Right, Door, At string }, ok bool) {
	resp, err := (&http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}).Get("http://" + address + "/chunk/attach?volume=n1")
	if err != nil {
		return s, false
	}
	defer resp.Body.Close()
	return s, json.NewDecoder(resp.Body).Decode(&s) == nil && resp.StatusCode == http.StatusOK
}

// processShows is for the time of a call: it has the volume's turn, and list
// shows what was seen before it.
func (h *hosted) processShows(t *testing.T, right, door string) {
	t.Helper()
	at := h.statusOfWish(t, "")
	poll(t, 20*time.Second, fmt.Sprintf("the process never shows right %q with the door %q", right, door), func() bool {
		s, ok := askProcess(at)
		return ok && s.Right == right && s.Door == door
	})
}

// statusHangs waits until the volume's process does not answer /status: its store
// keeps the lock while the disk hangs.
func (h *hosted) statusHangs(t *testing.T) {
	t.Helper()
	at := h.statusOfWish(t, "")
	poll(t, 30*time.Second, "/status goes on to answer: the store's lock is free and the test shows nothing", func() bool {
		resp, err := (&http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}).Get("http://" + at + "/status?volume=n1")
		if err == nil {
			resp.Body.Close()
		}
		var late net.Error
		return errors.As(err, &late) && late.Timeout()
	})
}

// aRelay stands at the status address of the wish, before the volume's process,
// and writes down what comes.
type aRelay struct {
	at      string
	ln      net.Listener
	to      atomic.Value              // the address of the process
	cut     atomic.Pointer[func(int)] // called before the nth call that changes something is passed on
	instead atomic.Pointer[string]    // told in place of the process's own at

	asked, answered atomic.Int32 // of /status

	mu    sync.Mutex
	told  string // the last at that the process answered to a question
	calls []relayCall
}

// relayCall changes something. told is the at that was answered before it came.
type relayCall struct{ path, at, told string }

func (r *aRelay) sent() []relayCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

// relayed puts a relay before the process that runs, and starts the program again.
func (h *hosted) relayed(t *testing.T) *aRelay {
	t.Helper()
	h.m.kill(t)
	r := &aRelay{at: net.JoinHostPort("127.0.0.1", strconv.Itoa(h.setup.Ports[1]))}
	var err error
	if r.ln, err = net.Listen("tcp", r.at); err != nil {
		t.Fatal(err)
	}
	r.to.Store(h.statusOfWish(t, r.at))
	srv := &http.Server{Handler: &httputil.ReverseProxy{
		Transport: &http.Transport{DisableKeepAlives: true},
		Rewrite: func(q *httputil.ProxyRequest) {
			if q.In.Method == http.MethodPost {
				b, _ := io.ReadAll(q.In.Body)
				q.Out.Body = io.NopCloser(bytes.NewReader(b))
				var body struct{ At string }
				_ = json.Unmarshal(b, &body)
				r.mu.Lock()
				r.calls = append(r.calls, relayCall{q.In.URL.Path, body.At, r.told})
				n := len(r.calls)
				r.mu.Unlock()
				if cut := r.cut.Load(); cut != nil {
					(*cut)(n)
				}
			}
			if q.In.URL.Path == "/status" {
				r.asked.Add(1)
			}
			q.Out.URL.Scheme, q.Out.URL.Host = "http", r.to.Load().(string)
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.Request.URL.Path == "/status" {
				r.answered.Add(1)
			}
			if resp.Request.Method != http.MethodGet || resp.Request.URL.Path != "/chunk/attach" {
				return nil
			}
			b, err := io.ReadAll(resp.Body)
			var s struct{ At string }
			if other := r.instead.Load(); err == nil && other != nil && json.Unmarshal(b, &s) == nil {
				b = bytes.Replace(b, []byte(s.At), []byte(*other), 1)
				resp.ContentLength = int64(len(b))
				resp.Header.Set("Content-Length", strconv.Itoa(len(b)))
			}
			resp.Body = io.NopCloser(bytes.NewReader(b))
			if err == nil && json.Unmarshal(b, &s) == nil {
				r.mu.Lock()
				r.told = s.At
				r.mu.Unlock()
			}
			return err
		},
	}}
	go func() { _ = srv.Serve(r.ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	h.start(t)
	return r
}

// A call goes out only for a wish that is safe, and only to the holder that the
// answer for the door names. Else nothing is sent, or the process refuses it.
func TestBlock13Host_ACallNeedsASafeWishAndItsHolder(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	c := a.mustDial(t)
	defer c.close()
	run := h.running(t, 1)
	between := h.relayed(t)
	h.shows(t, 60*time.Second, a.Right, "open")
	all := func(when, outcome, reason string, sent int) {
		t.Helper()
		before := len(between.sent())
		requireNo(t, "an attach "+when, h.call(t, "attach", h.attachCall(1, a.Right)), outcome, reason)
		requireNo(t, "a save "+when, h.call(t, "save", h.saveCall(1, a.Right)), outcome, reason)
		requireNo(t, "a wake "+when, h.call(t, "wake", h.wakeCall(1, a.Right)), outcome, reason)
		if n := len(between.sent()) - before; n != sent {
			t.Errorf("%s: %d calls came to the process; want %d", when, n, sent)
		}
		h.processShows(t, a.Right, "open")
	}
	told, _ := askProcess(h.statusOfWish(t, ""))
	id, epoch, _ := strings.Cut(told.At, ",")
	n, err := strconv.ParseUint(epoch, 10, 64)
	if err != nil {
		t.Fatalf("the process tells its holder as %q", told.At)
	}
	other := strings.Repeat("f", len(id)) + "," + epoch
	between.instead.Store(&other)
	all("at another volume", "refused", "right_not_known", 0)
	other2 := id + "," + strconv.FormatUint(n+1, 10)
	between.instead.Store(&other2)
	all("at another holder", "not_done", "named_incarnation_mismatch", 3)
	between.instead.Store(nil)

	h.m.kill(t)
	tracer := h.startInjected(t, syncs, "error=EIO", filepath.Dir(h.file()))
	all("while the wish cannot be made safe", "not_known", "wish_not_safe", 0)
	if h.failedSyncs(t, tracer) == 0 {
		t.Errorf("no sync failed: the test shows nothing; strace: %s", tracer.tail(5))
	}
	h.requireSameRun(t, run)
	c.write(t, 7, fill("goes on.")) // the host was not touched by any of it
	tracer.kill(t)
	h.shows(t, 90*time.Second, a.Right, "open") // the wish is safe
	before := len(between.sent())
	if s := h.call(t, "save", h.saveCall(1, a.Right)); s.Outcome != "saved" || len(between.sent()) != before+1 {
		t.Errorf("one save when the wish is safe: %+v, and %d calls came to the process; want saved with one", s, len(between.sent())-before)
	}
}

// The volume's process is replaced between the program's question and its call:
// the same number, the same copy. The right is the guard: if the process before left
// no note, what it had saved or let in is not there, and an attach is the one of a
// cold boot. With its note the right goes on, and the next process does the call.
//
// The relay holds the call until the next process is there, and gives it to that.
func TestBlock13Host_TheProcessIsReplacedInACall(t *testing.T) {
	for _, e := range []struct {
		name, noted, reason string // noted: the door with the note. reason: of the no without it
		args                func(h *hosted, right string) map[string]any
	}{
		{"save", "open", "right_not_alive", func(h *hosted, right string) map[string]any { return h.saveCall(1, right) }},
		{"wake", "saved", "not_saved", func(h *hosted, right string) map[string]any { return h.wakeCall(1, right) }},
		{"attach", "open", "", func(h *hosted, right string) map[string]any { return h.attachCall(1, right) }},
	} {
		replaced := func(t *testing.T, note bool) {
			h := newHosted(t, newWished(t), true)
			h.upWithRights(t)
			h.reboot(t, nil) // the unit of a first start claims, and cannot be started twice
			h.shows(t, 2*time.Minute, "none", "closed")

			between := h.relayed(t)
			a := h.attached(t, "attach", h.attachCall(1, "none"))
			c := a.mustDial(t)
			c.write(t, 3, fill("written!"))
			c.flush(t)
			if e.name == "wake" {
				h.saved(t, 1, a.Right)
			}
			c.close()

			was, before := h.running(t, 1), len(between.sent())
			came, goes := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(goes) })
			t.Cleanup(release)
			hold := func(n int) {
				if n == before+1 {
					close(came)
					<-goes
				}
			}
			between.cut.Store(&hold)
			call := h.later(e.name, e.args(h, a.Right))
			select {
			case <-came:
			case got := <-call:
				t.Fatalf("the call was answered before it came to the process: %+v", got)
			case <-time.After(30 * time.Second):
				t.Fatal("the call never came to the process")
			}
			_ = between.ln.Close() // the next process takes the address of the wish
			door := e.noted
			if !note { // a directory where the note is to be written: the process leaves none
				door = "ended"
				if err := os.Mkdir(filepath.Join(durable.HostVolumeLockDir, h.id.String()+".note.new"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			runTool(t, "systemctl", "restart", was.unit)
			if now := h.running(t, 1); now.pid == was.pid || now.unit != was.unit {
				t.Fatalf("the process was not replaced: %+v, was %+v", now, was)
			}
			h.processShows(t, a.Right, door)
			next, ok := askProcess(between.at)
			between.to.Store(between.at)
			release()
			got := answered(t, call, 2*answerLimit, e.name)
			calls := between.sent()[before:]
			if len(calls) != 1 {
				t.Fatalf("the call came to the process %d times: %+v; want once", len(calls), calls)
			}
			// The same holder: at cannot tell the two processes apart, and the call had it.
			if c := calls[0]; !ok || c.told == "" || !strings.HasPrefix(c.told, h.id.String()+",") || c.at != c.told || next.At != c.told {
				t.Errorf("the process before told at %q, the call carried %q, the next process tells %q (%t); want one", c.told, c.at, next.At, ok)
			}
			switch {
			case !note && e.reason != "":
				requireNo(t, e.name+" in the next process", got, "not_done", e.reason)
				got = h.attached(t, "attach", h.attachCall(1, a.Right))
			case e.name == "save":
				if got.Outcome != "saved" || got.Right != a.Right {
					t.Errorf("save in the next process: %+v; want saved, right %s", got, a.Right)
				}
				got = h.attached(t, "wake", h.wakeCall(1, a.Right))
			default:
				h.requireAttached(t, e.name, got)
			}
			c2 := got.mustDial(t)
			defer c2.close()
			if !bytes.Equal(c2.read(t, 3, 4096), fill("written!")) {
				t.Error("what was written before is not there")
			}
		}
		t.Run(e.name, func(t *testing.T) { replaced(t, false) })
		t.Run(e.name+" with the note", func(t *testing.T) { replaced(t, true) })
	}
}

// The volume's process is gone and another program has its status port. It
// says yes to everything, and nobody asks it.
func TestBlock13Host_AnotherProgramHasTheStatusPort(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	status := h.statusOfWish(t, "")
	r := h.running(t, 1)
	gone := watched(t, r)
	if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	poll(t, 30*time.Second, "the process outlives its kill", gone)
	var asked atomic.Int64
	ln, err := net.Listen("tcp", status)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		asked.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"volumeID":"n1","right":%q,"door":"open","at":"%s,1","hostNQN":"nqn.x:y","hostID":"00000000-0000-4000-8000-000000000001","address":%q,"FrontendPrimaryReady":true}`, a.Right, h.id, a.Address)
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	h.down(t, "unclean_end")
	for name, args := range map[string]map[string]any{"attach": h.attachCall(1, a.Right), "save": h.saveCall(1, a.Right), "wake": h.wakeCall(1, a.Right)} {
		requireNo(t, name+" with another program at the port", h.call(t, name, args), "refused", "not_serving")
	}
	if n := asked.Load(); n != 0 {
		t.Errorf("the other program was asked %d times", n)
	}
}

// Who has the name gets in, so it stands in the answer only.
func TestBlock13Host_TheNameIsNotKept(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	h.upWithRights(t)
	a := h.attached(t, "attach", h.attachCall(1, "none"))
	a.mustDial(t).close()
	requireNo(t, "an attach that expects another right", h.call(t, "attach", h.attachCall(1, "none")), "not_done", "right_mismatch")
	h.saved(t, 1, a.Right)
	b := h.attached(t, "wake", h.wakeCall(1, a.Right))
	b.mustDial(t).close()
	h.shows(t, 30*time.Second, b.Right, "open")
	if a.DHCHAPSecret+b.DHCHAPSecret != "" {
		t.Error("a volume without a login has a secret")
	}
	h.keptNowhere(t, a, b)
}

// keptNowhere: what these hosts log in with is in no log, in no list and in no file.
func (h *hosted) keptNowhere(t *testing.T, hosts ...hostAnswer) {
	t.Helper()
	l, err := h.list()
	if err != nil {
		t.Fatal(err)
	}
	listed, err := json.Marshal(l.raw)
	if err != nil {
		t.Fatal(err)
	}
	texts := map[string]string{"list": string(listed), "the volume's journal": runTool(t, "journalctl", "--no-pager", "-o", "cat", "-u", unitName(h.id.String(), 1))}
	log, err := os.ReadFile(h.m.log)
	if err != nil {
		t.Fatal(err)
	}
	texts["the program's log"] = string(log)
	if !strings.Contains(texts["the program's log"], "/wake") {
		t.Fatalf("the program's log does not have the calls: the test shows nothing:\n%s", h.m.tail(20))
	}
	for _, x := range hosts {
		secrets := []string{x.HostNQN, x.HostID, strings.ReplaceAll(x.HostID, "-", "")}
		if x.DHCHAPSecret != "" {
			secrets = append(secrets, x.DHCHAPSecret, strings.Split(x.DHCHAPSecret, ":")[2])
		}
		for _, secret := range secrets {
			for where, text := range texts {
				if strings.Contains(text, secret) {
					t.Errorf("%s has the name of the host of right %s", where, x.Right)
				}
			}
			out, err := exec.Command("grep", "-rlaF", "-D", "skip", "-e", secret, h.w.d.at, "/run/sw-block", "/var/lib/sw-block", filepath.Dir(hostSetupFile)).CombinedOutput()
			var exit *exec.ExitError
			if err == nil || !errors.As(err, &exit) || exit.ExitCode() != 1 { // 1: found nowhere
				t.Errorf("the name of the host of right %s is in %s (%v)", x.Right, out, err)
			}
		}
	}
}

// A volume that has no rights has none of these calls.
func TestBlock13Host_NoRightsNoCalls(t *testing.T) {
	h := newHosted(t, newWished(t), true)
	run := h.requireServes(t, h.call(t, "start", h.first(0)), 1)
	for name, args := range map[string]map[string]any{"attach": h.attachCall(1, "none"), "save": h.saveCall(1, "none"), "wake": h.wakeCall(1, "none")} {
		requireNo(t, name+" without rights", h.call(t, name, args), "refused", "no_rights")
	}
	if v := h.volume(t); v.State != "serving" || v.Right != "" || v.Door != "" {
		t.Errorf("list shows %+v; want serving, and no right", v)
	}
	h.requireSameRun(t, run)
}
