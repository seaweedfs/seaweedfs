//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

// unsavedSeen is what list says of the volume's unsaved writes.
type unsavedSeen struct {
	State, Bound, Reason string
	Seconds              int64
	LimitSeconds         int64 `json:"limit_seconds"`
	Alarm                bool
}

func (h *hosted) unsaved(t *testing.T) unsavedSeen {
	t.Helper()
	l, err := h.list()
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range l.raw {
		var v struct {
			ID      string
			Unsaved *unsavedSeen
		}
		if err := json.Unmarshal(raw, &v); err != nil {
			t.Fatal(err)
		}
		if v.ID == h.id.String() && v.Unsaved != nil {
			return *v.Unsaved
		}
	}
	return unsavedSeen{}
}

func (h *hosted) metrics(t *testing.T) string {
	t.Helper()
	resp, err := atDoor(20 * time.Second).Get("http://host/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("the metrics: %s, %v", resp.Status, err)
	}
	return string(b)
}

// ageWatch is one volume's age, as list has told it since it was last saved.
type ageWatch struct {
	*hosted
	last int64
}

// require: within 40 s list has the state, and keeps it for 15 s, which is one
// question and its answer. In that time and since the call before, the age never
// falls: only a save makes it smaller. Then it is not less than the time since the
// write and at most 20 s more, by the test's own clock, which does not follow the
// machine's.
func (h *ageWatch) require(t *testing.T, when, state string, since time.Time) unsavedSeen {
	t.Helper()
	var u unsavedSeen
	poll(t, 40*time.Second, when+": list never says "+state, func() bool {
		u = h.unsaved(t)
		return u.State == state || u.State == "over" && !since.IsZero() // that is told below
	})
	want := time.Duration(0)
	if since.IsZero() {
		h.last = 0
	} else {
		began := time.Now()
		poll(t, 40*time.Second, when, func() bool {
			if u = h.unsaved(t); u.State != state {
				t.Fatalf("%s: %+v; want %s for 15 s", when, u, state)
			}
			if u.Seconds < h.last-2 {
				t.Fatalf("%s: the age fell from %d to %d s without a save: %+v", when, h.last, u.Seconds, u)
			}
			h.last = u.Seconds
			return time.Since(began) >= 15*time.Second
		})
		want = time.Since(since)
	}
	d := time.Duration(u.Seconds)*time.Second - want
	t.Logf("UNSAVED %s: %+v, %.0f s since the write", when, u, want.Seconds())
	if u.Bound != "at_most" || u.LimitSeconds != 600 || d < -2*time.Second || d > 20*time.Second || u.Alarm != (u.Seconds > 600) {
		t.Fatalf("%s: %+v; want at_most, a limit of 600 s, %.0f s and at most 20 more, and the alarm over the limit", when, u, want.Seconds())
	}
	return u
}

// requireStoppedState: within 60 s list calls the volume stopped, says why, and has
// no age and no alarm.
func (h *hosted) requireStoppedState(t *testing.T, when string) {
	t.Helper()
	var u unsavedSeen
	poll(t, 60*time.Second, when+": list never says stopped", func() bool { u = h.unsaved(t); return u.State == "stopped" })
	if u.Bound != "not_known" || u.Alarm || !strings.Contains(u.Reason, "stop_covered") {
		t.Fatalf("%s: %+v; want no age, no alarm, and that the record says stop_covered", when, u)
	}
}

// setClock moves the machine's clock.
func setClock(t *testing.T, by time.Duration) {
	t.Helper()
	runTool(t, "date", "-s", "@"+fmt.Sprint(time.Now().Round(0).Add(by).Unix()))
}

// A call for a restore makes no new copy yet. When it is refused, the age that was
// known goes on.
func TestBlock13Host_ARefusedRestoreKeepsTheAge(t *testing.T) {
	h := &ageWatch{hosted: newHosted(t, newWished(t), true)}
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.require(t, "nothing written", "saved", time.Time{})
	at := time.Now()
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireStoppedState(t, "stopped with its last save")
	if b := h.call(t, "start", h.restore(2, h.record(t))); b.Outcome != "down" || b.Reason != "opening_refused" || !strings.Contains(b.Detail, "this root is the copy the record names") {
		t.Fatalf("a restore on the copy that the record names: %+v; want down, opening_refused, and that this is the copy", b)
	}
	h.require(t, "the restore was refused", "not_known", at)
}

// A volume with a clean stop is stopped, also for a program that begins anew. One that
// is killed goes on getting older. After a boot the guard is gone, and only the record
// of an earlier run is there: stopped, never saved.
// Then the store is away for 11 minutes: the alarm comes at the limit and ends with
// the next save, whatever the machine's clock says.
func TestBlock13Host_TheUnsavedLimit(t *testing.T) {
	h := &ageWatch{hosted: newHosted(t, newWished(t), true)}
	a := h.call(t, "start", h.first(0))
	h.requireServes(t, a, 1)
	h.require(t, "nothing written", "saved", time.Time{})
	h.requireStopped(t, h.call(t, "stop", h.seen(1)), 2, a.Address)
	h.requireStoppedState(t, "stopped with its last save")
	h.killed(t)
	h.requireStoppedState(t, "stopped, and the program began anew")
	a = h.call(t, "start", h.again(2))
	r := h.requireServes(t, a, 3)

	cluster := h.w.p.env.cluster
	write := func(block []byte) time.Time {
		t.Helper()
		at := time.Now()
		c, err := dialNVMeErr(a.Address, plannedHandoffNQN)
		if err != nil {
			t.Fatal(err)
		}
		defer c.close()
		c.write(t, keptBlock, block)
		c.flush(t)
		return at
	}
	cluster.stopProc(t, "filer")
	at := write(keptBytes)
	h.require(t, "written", "within", at)
	if err := syscall.Kill(r.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	h.require(t, "the volume was killed", "not_known", at)
	h.call(t, "stop", h.seen(3))
	h.require(t, "it was stopped after that", "not_known", at)
	h.reboot(t, nil)
	h.requireStoppedState(t, "killed, stopped and booted") // the record is the one of the run before: it says stopped, and not saved
	cluster.restartProc(t, "filer")
	a = h.call(t, "start", h.again(4))
	h.requireServes(t, a, 5)
	poll(t, 11*time.Minute, "no save after the boot", func() bool { return h.unsaved(t).State == "saved" })
	h.last = 0

	saved := h.record(t).Position
	cluster.stopProc(t, "filer")
	at = write(lostBytes)
	h.require(t, "the store is away", "within", at)
	_ = exec.Command("timedatectl", "set-ntp", "false").Run() // else the machine sets it back in between
	for _, by := range []time.Duration{time.Hour, -2 * time.Hour, time.Hour} {
		setClock(t, by)
		h.require(t, fmt.Sprintf("the clock was moved by %s", by), "within", at)
	}
	h.killed(t)
	h.require(t, "the program began anew", "within", at)

	poll(t, 11*time.Minute, "no alarm at the limit", func() bool {
		u := h.unsaved(t)
		if age := time.Since(at); u.Alarm && age < 10*time.Minute-2*time.Second || !u.Alarm && u.State != "within" {
			t.Fatalf("%s after the write: %+v; want within, and the alarm at 10 minutes", age, u)
		}
		return u.Alarm
	})
	if u := h.require(t, "over the limit", "over", at); u.Reason == "" {
		t.Errorf("over the limit: %+v; want the reason", u)
	}
	if m, want := h.metrics(t), fmt.Sprintf("swblock_unsaved_alarm{volume=%q} 1\n", h.id); !strings.Contains(m, want) {
		t.Errorf("the metrics have no line %q:\n%s", want, m)
	}
	cluster.restartProc(t, "filer")
	poll(t, 6*time.Minute, "no save after the store came back", func() bool { return h.unsaved(t).State == "saved" })
	h.require(t, "the store is back", "saved", time.Time{})
	if now := h.record(t).Position; now <= saved {
		t.Errorf("list says saved, and the record's position is %d, was %d", now, saved)
	}
}
