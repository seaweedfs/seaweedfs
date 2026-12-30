package node

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A life is a volume's process and this program's look at it every 10 s, on a
// clock of the test's own. The limit is 10 minutes.
type life struct {
	t    *testing.T
	now  time.Time
	e    *exposure
	run  string // "": no process
	copy string
	// since is the process's own moment; zero: it does not know.
	since, opened time.Time
	saved, mute   bool
}

func newLife(t *testing.T) *life {
	return &life{t: t, now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), e: &exposure{}, copy: "copy-1"}
}

func (l *life) start(run string) {
	l.run, l.since, l.opened, l.saved = run, time.Time{}, l.now, false
	l.look()
}

func (l *life) killed() { l.e.ended(l.now, "") }

func (l *life) sample() *unsavedSample {
	switch {
	case l.mute:
		return nil
	case l.saved:
		return &unsavedSample{State: "saved", Copy: l.copy}
	case l.since.IsZero():
		return &unsavedSample{State: "not_known", Seconds: int64(l.now.Sub(l.opened) / time.Second), Copy: l.copy}
	}
	s := &unsavedSample{State: "within", Seconds: int64(l.now.Sub(l.since) / time.Second), Copy: l.copy}
	if s.Seconds > 600 {
		s.State, s.Reason = "over", "the last save failed"
	}
	return s
}

func (l *life) look() {
	if l.run != "" {
		l.e.runs(l.now, l.run)
		l.e.answered(l.now, l.run, l.sample())
	}
}

func (l *life) pass(d time.Duration) {
	for end := l.now.Add(d); l.now.Before(end); {
		l.now = l.now.Add(10 * time.Second)
		l.look()
	}
}

// want: the seconds are want, or up to 11 more: a look and a part of a second.
func (l *life) want(when, state, bound string, want time.Duration, alarm bool) {
	l.t.Helper()
	v := l.e.view(l.now, 10*time.Minute)
	if d := time.Duration(v.Seconds)*time.Second - want; v.State != state || v.Bound != bound || d < 0 || d > 11*time.Second || v.Alarm != alarm {
		l.t.Errorf("%s: %+v; want %s, %s, %.0f s, alarm %t", when, v, state, bound, want.Seconds(), alarm)
	}
}

// The process is killed with unsaved writes and started again on its copy.
func TestUnsavedOverARestartOfTheProcess(t *testing.T) {
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(time.Minute)
	l.saved, l.since = false, l.now
	l.pass(4 * time.Minute)
	l.killed()
	l.want("killed", "not_known", "at_most", 4*time.Minute, false)
	l.start("run-2")
	l.want("started again", "within", "at_most", 4*time.Minute, false)
	l.pass(5 * time.Minute)
	l.want("5 minutes later", "within", "at_most", 9*time.Minute, false)
	l.pass(2 * time.Minute)
	l.want("7 minutes later", "over", "at_most", 11*time.Minute, true)
	l.saved = true
	l.pass(10 * time.Second)
	l.want("saved", "saved", "at_most", 0, false)
}

// The process dies every 5 minutes and never saves: the alarm comes at L.
func TestUnsavedOfAProcessThatDiesAgainAndAgain(t *testing.T) {
	l := newLife(t)
	l.start("run-0")
	l.saved = true
	l.pass(10 * time.Second)
	for i := range 4 {
		l.killed()
		l.start("run-" + string(rune('1'+i)))
		l.pass(5 * time.Minute)
		age := time.Duration(i+1) * 5 * time.Minute
		if v := l.e.view(l.now, 10*time.Minute); v.Alarm != (v.Seconds > 600) || v.Bound != "at_most" || time.Duration(v.Seconds)*time.Second < age {
			t.Fatalf("after %s without a save: %+v", age, v)
		}
	}
	if !l.e.view(l.now, 10*time.Minute).Alarm {
		t.Error("20 minutes without a save: no alarm")
	}
}

// This program and the process both begin anew every L/2. A stated limit: no
// alarm of ours. Every answer says so from the first second, and the platform's
// rule rings by its own clock.
func TestUnsavedWhenBothBeginAnewAgainAndAgain(t *testing.T) {
	l := newLife(t)
	var bad time.Time // the platform: since when neither saved nor within
	rings := false
	platform := func(state string) {
		if state == "saved" || state == "within" {
			bad = time.Time{}
		} else if bad.IsZero() {
			bad = l.now
		} else if l.now.Sub(bad) > 10*time.Minute {
			rings = true
		}
	}
	for i := range 4 {
		l.e = &exposure{}
		platform("") // no answer at all while nobody runs
		if v := l.e.view(l.now, 10*time.Minute); v.State != "not_known" || v.Bound != "not_known" {
			t.Fatalf("before the first look: %+v; want not_known, not a healthy zero", v)
		}
		l.start("run-" + string(rune('1'+i)))
		for range 30 {
			v := l.e.view(l.now, 10*time.Minute)
			if v.State != "not_known" || v.Bound != "not_known" || v.Alarm {
				t.Fatalf("life %d: %+v; want not_known without an alarm", i, v)
			}
			platform(v.State)
			l.pass(10 * time.Second)
		}
	}
	if !rings {
		t.Error("20 minutes not known: the platform's rule did not ring")
	}
}

// An answer of a run that has ended comes late: it says what was when the
// process was asked, and nothing of the next run.
func TestUnsavedALateAnswerOfARunThatEnded(t *testing.T) {
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(10 * time.Second)
	l.saved, l.since = false, l.now
	l.pass(11 * time.Minute)
	l.want("before", "over", "at_most", 11*time.Minute, true)
	asked, late := l.now, &unsavedSample{State: "saved", Copy: l.copy}
	l.killed()
	l.want("after its end", "not_known", "at_most", 11*time.Minute, true)
	l.now = l.now.Add(20 * time.Second)
	l.e.answered(asked, "run-1", late)
	l.want("the answer came", "not_known", "at_most", 20*time.Second, false)
	l.start("run-2")
	l.pass(5 * time.Minute)
	l.e.answered(l.now, "run-1", nil)
	l.e.answered(asked, "run-1", late)
	l.want("beside the next run", "within", "at_most", 5*time.Minute+20*time.Second, false)

	l.killed()
	l.copy = "copy-2"
	l.start("run-3")
	l.e.answered(l.now, "run-1", late)
	l.want("beside the other copy", "not_known", "not_known", 0, false)
}

// A restore, or a new claim, on the same server is another copy.
func TestUnsavedAnotherCopyBeginsAnew(t *testing.T) {
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(10 * time.Second)
	l.saved, l.since = false, l.now
	l.pass(11 * time.Minute)
	l.killed()
	l.mute = true
	for i := range 6 { // restores that are refused: each process ends before it serves
		l.start(fmt.Sprintf("refused-%d", i))
		l.want("a restore is on its way", "not_known", "at_most", 11*time.Minute, true)
		l.killed()
		l.want("it was refused", "not_known", "at_most", 11*time.Minute, true)
	}
	l.copy, l.mute = "copy-2", false
	l.start("run-2")
	l.want("restored", "not_known", "not_known", 0, false)
	l.since = l.now
	l.pass(2 * time.Minute)
	l.want("2 minutes after its first save", "within", "at_most", 2*time.Minute, false)
}

// A process that names no copy proves no other one.
func TestUnsavedAnAnswerWithoutACopy(t *testing.T) {
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(10 * time.Second)
	l.saved, l.since = false, l.now
	l.pass(11 * time.Minute)
	l.killed()
	l.copy, l.saved = "", true
	l.start("run-2")
	l.saved = true
	l.look()
	l.want("it says saved, and not of what", "not_known", "at_most", 11*time.Minute, true)
}

// The process hangs. Its last word is not taken for its state.
func TestUnsavedOfAProcessThatDoesNotAnswer(t *testing.T) {
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(time.Minute)
	l.mute = true
	l.pass(10 * time.Second)
	l.want("silent once", "not_known", "at_most", 10*time.Second, false)
	l.pass(9*time.Minute - 10*time.Second)
	l.want("silent for 9 minutes", "not_known", "at_most", 9*time.Minute, false)
	l.pass(2 * time.Minute)
	l.want("silent for 11 minutes", "not_known", "at_most", 11*time.Minute, true)
	l.mute = false
	l.pass(10 * time.Second)
	l.want("it answers", "saved", "at_most", 0, false)
}

// A stopped volume whose record says that all was saved is stopped, for as long as it
// is, and never called saved. Without that record the time goes on.
func TestUnsavedAfterTheEndOfTheProcess(t *testing.T) {
	const says = "the record says stop_covered"
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(10 * time.Second)
	l.saved, l.since = false, l.now
	l.pass(time.Minute)
	l.run = ""
	l.e.ended(l.now, says)
	for range 3 * 24 {
		l.now = l.now.Add(time.Hour)
		l.e.ended(l.now, says)
	}
	l.want("asleep for three days", "stopped", "not_known", 0, false)
	if v := l.e.view(l.now, 10*time.Minute); v.Reason != says {
		t.Errorf("stopped: %+v; want what the record says", v)
	}
	l.start("run-2") // its process says from when on nothing was unsaved
	l.since = l.now
	l.pass(time.Minute)
	l.want("started, one write", "within", "at_most", time.Minute, false)

	l = newLife(t) // this program began beside it
	l.e.ended(l.now, says)
	l.now = l.now.Add(time.Hour)
	l.want("read after a start of this program", "stopped", "not_known", 0, false)

	l = newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(10 * time.Second)
	l.saved, l.since = false, l.now
	l.pass(time.Minute)
	l.run = ""
	l.killed()
	l.pass(20 * time.Minute)
	l.want("without the record", "not_known", "at_most", 21*time.Minute, true)
}

// A process that runs may have written before it was seen, and may end before its
// first answer: the moment is the one before its start.
func TestUnsavedARunThatWasNotAsked(t *testing.T) {
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(10 * time.Second)
	l.e.ended(l.now, "all was saved")
	for range 8 {
		l.now = l.now.Add(time.Minute)
		l.e.ended(l.now, "all was saved") // the record can be of an earlier process
	}
	l.mute = true
	l.start("run-2")
	l.want("started, no answer", "not_known", "at_most", 8*time.Minute, false)
	l.now = l.now.Add(3 * time.Minute)
	l.killed()
	l.want("ended without an answer", "not_known", "at_most", 11*time.Minute, true)
}

// Without a limit nothing rings.
func TestUnsavedWithoutALimit(t *testing.T) {
	e, now := &exposure{}, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	e.runs(now, "run-1")
	e.answered(now, "run-1", &unsavedSample{State: "within", Seconds: 86400, Copy: "c"})
	if v := e.view(now, 0); v.State != "within" || v.Alarm || v.LimitSeconds != 0 || v.Seconds < 86400 {
		t.Errorf("%+v; want within, a day, no alarm", v)
	}
}

// Nobody asks any more, as when the disk hangs: the last answer gets old.
func TestUnsavedWhenNobodyAsks(t *testing.T) {
	l := newLife(t)
	l.start("run-1")
	l.saved = true
	l.pass(time.Minute)
	l.now = l.now.Add(20 * time.Second)
	l.want("20 s after the last answer", "saved", "at_most", 0, false)
	l.now = l.now.Add(11 * time.Minute)
	l.want("11 minutes later", "not_known", "at_most", 11*time.Minute+20*time.Second, true)
}

func TestUnsavedWhatTheRecordOfAStoppedVolumeSays(t *testing.T) {
	covered := &exitRecord{Reason: "stop_covered", DecidedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	stop := newWish(7, wantStop, nil, "")
	for _, c := range []struct {
		name  string
		w     wish
		r     *exitRecord
		guard bool
		want  string
	}{
		{"a last save", stop, covered, false, "the record of its last exit says stop_covered, 2026-01-01T00:00:00Z"},
		{"a detach", stop, &exitRecord{Reason: "named_detached"}, false, "the record of its last exit says named_detached, 0001-01-01T00:00:00Z"},
		{"it shall run", newWish(7, wantRun, nil, ""), covered, false, ""},
		{"a guard: a process did not close its store", stop, covered, true, ""},
		{"another end", stop, &exitRecord{Reason: "stop_not_committed"}, false, ""},
		{"none", stop, nil, false, ""},
	} {
		if got := lastSave(c.w, c.r, c.guard); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

func TestUnsavedLimitOfAWish(t *testing.T) {
	for _, c := range []struct {
		args []string
		want time.Duration
	}{
		{nil, 10 * time.Minute},
		{[]string{"--unsaved-limit", "1h"}, time.Hour},
		{[]string{"--chunk-capture-interval", "24h"}, 24*time.Hour + 10*time.Minute},
		{[]string{"--chunk-capture-interval", "0"}, 0},
	} {
		if got := newWish(1, wantRun, c.args, "").unsavedLimit(); got != c.want {
			t.Errorf("%q: %s; want %s", c.args, got, c.want)
		}
	}
}

// What is not known is no healthy number in the metrics.
func TestUnsavedMetrics(t *testing.T) {
	l := List{Volumes: []View{
		{ID: "a", Unsaved: &unsavedView{State: "over", Bound: "at_most", Seconds: 700, Alarm: true}},
		{ID: "b", Unsaved: &unsavedView{State: "not_known", Bound: "not_known"}},
		{ID: "c"},
		{ID: "d", Unsaved: &unsavedView{State: "stopped", Bound: "not_known"}},
	}}
	var b strings.Builder
	l.metrics(&b)
	for _, want := range []string{"swblock_unsaved_seconds{volume=\"a\"} 700\n", "swblock_unsaved_alarm{volume=\"a\"} 1\n", "swblock_unsaved_alarm{volume=\"b\"} 0\n",
		"swblock_unsaved_state{volume=\"b\",state=\"not_known\"} 1\n", "swblock_unsaved_state{volume=\"a\",state=\"saved\"} 0\n",
		"swblock_unsaved_state{volume=\"d\",state=\"stopped\"} 1\n"} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("no line %q", want)
		}
	}
	for _, not := range []string{"seconds{volume=\"b\"}", "volume=\"c\""} {
		if strings.Contains(b.String(), not) {
			t.Errorf("%q is told", not)
		}
	}
}
