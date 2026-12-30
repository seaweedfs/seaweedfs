package node

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

const (
	unsavedEvery = 10 * time.Second // how often a volume's process is asked
	unsavedHeard = 30 * time.Second // an older answer says nothing of now
)

// unsavedView is what list and the metrics tell of a volume's unsaved writes.
type unsavedView struct {
	State        string `json:"state"`         // saved, within, over, stopped or not_known
	Bound        string `json:"bound"`         // how good Seconds is: at_most, or not_known: the writes can be older
	Seconds      int64  `json:"seconds"`       // since nothing was unsaved, as far as this program knows
	LimitSeconds int64  `json:"limit_seconds"` // 0: none, and no alarm
	Alarm        bool   `json:"alarm"`
	Reason       string `json:"reason,omitempty"`
}

// unsavedSample is what a volume's process says of itself.
type unsavedSample struct {
	State   string `json:"state"`
	Seconds int64  `json:"seconds"`
	Reason  string `json:"reason"`
	Copy    string `json:"copy"`
}

// exposure is what this program knows of the unsaved writes of one volume. The
// process knows when nothing was unsaved, and forgets it when it ends; here the
// moment outlives the process. It is a bound: nothing was unsaved then, and it can
// have been later. It belongs to one local copy, and only an answer of a process moves
// it. Nothing of it is on a disk: when this program begins anew too, the
// age is not known.
type exposure struct {
	run     string    // the invocation of the process that is there; "": none
	owner   string    // the local copy that since belongs to
	since   time.Time // zero: no moment is known
	unknown time.Time // since when no moment is known
	reason  string
	heard   heard
	at      time.Time // when the last question that was answered was asked
}

// heard is what was heard last.
type heard int

const (
	nothing heard = iota // no answer since the process began, or since it ended
	unsaved              // the process has writes to save, or does not know
	saved                // the process had nothing to save
	stopped              // it shall not run, and by the record of its last exit all was saved
)

// runs: this process is there now. It may have written before it was seen.
func (e *exposure) runs(now time.Time, run string) {
	if run == e.run {
		return
	}
	e.run, e.heard = run, nothing
	e.begin(now)
}

func (e *exposure) begin(now time.Time) {
	if e.since.IsZero() && e.unknown.IsZero() {
		e.unknown = now
	}
}

// answered takes the answer of a run to a question asked at asked; nil: none came.
// It says what was then. When the run is not there any more, it can still move the
// moment of the same copy, and says nothing of the state. Only the process that is
// there shows that the volume has another copy now: no call does, for it can fail.
func (e *exposure) answered(asked time.Time, run string, s *unsavedSample) {
	there := run != "" && run == e.run
	if s == nil || s.Copy == "" { // or it does not say of what
		if there {
			e.heard = nothing
		}
		return
	}
	if s.Copy != e.owner {
		if !there {
			return
		}
		if e.owner != "" {
			e.since, e.unknown = time.Time{}, time.Time{}
		}
		e.owner = s.Copy
	}
	seconds := time.Duration(s.Seconds) * time.Second
	h := unsaved
	switch s.State {
	case "saved":
		h = saved
		e.nothingUnsaved(asked)
	case "within", "over":
		e.nothingUnsaved(asked.Add(-seconds - time.Second)) // its seconds are whole ones
	default:
		e.begin(asked.Add(-seconds))
	}
	if there {
		e.heard, e.reason, e.at = h, s.Reason, asked
	}
}

func (e *exposure) nothingUnsaved(at time.Time) {
	if at.After(e.since) {
		e.since, e.unknown = at, time.Time{}
	}
}

// ended: no process is there. lastSave, of a volume that shall not run: what the
// record of its last exit says, if that is that all was saved.
func (e *exposure) ended(now time.Time, lastSave string) {
	e.run, e.heard = "", nothing
	if lastSave != "" {
		e.heard, e.reason = stopped, lastSave
	}
	e.begin(now)
}

// view is what is known at now, with a limit; 0: none.
func (e *exposure) view(now time.Time, limit time.Duration) unsavedView {
	v := unsavedView{State: "not_known", Bound: "at_most", LimitSeconds: int64(limit / time.Second)}
	heard := e.heard
	if heard == stopped {
		v.State, v.Bound, v.Reason = "stopped", "not_known", e.reason
		return v
	}
	if now.Sub(e.at) > unsavedHeard {
		heard = nothing // nobody could ask: the disk or the process hangs
	}
	if heard == saved {
		v.State = "saved"
		return v
	}
	from := e.since
	if from.IsZero() {
		v.Bound, from = "not_known", e.unknown
	}
	if from.IsZero() {
		return v
	}
	age := now.Sub(from)
	v.Seconds = int64(age / time.Second)
	over := limit > 0 && age > limit
	if heard == unsaved && v.Bound == "at_most" {
		if v.State = "within"; over {
			v.State = "over"
		}
	}
	if v.Alarm = over; over {
		v.Reason = e.reason
	}
	return v
}

// lastSave is what the record of a stopped volume's last exit says, if that is that
// all was saved. It can be the record of an earlier process: one that is killed
// writes none. So the state is not called saved.
func lastSave(w wish, r *exitRecord, guard bool) string {
	if w.Want != wantStop || guard || r == nil || r.Reason != "stop_covered" && r.Reason != "named_detached" {
		return ""
	}
	return fmt.Sprintf("the record of its last exit says %s, %s", r.Reason, r.DecidedAt.UTC().Format(time.RFC3339))
}

func (w wish) unsavedLimit() time.Duration {
	limit, _ := time.ParseDuration(w.arg("--unsaved-limit"))
	interval, err := time.ParseDuration(w.arg("--chunk-capture-interval"))
	return durable.NamedUnsavedLimit(limit, interval, err == nil)
}

// lookAtUnsaved takes what the loop has seen of the volume's processes, and asks
// the one that is there beside the loop's work.
func (n *Node) lookAtUnsaved(v *volume, d *openDisk, w wish, of []aUnit) {
	now, run := time.Now(), ""
	if u, there := find(of, unitName(v.id, *w.N)); there {
		run = u.invocation
	} else if len(of) > 0 {
		run = of[0].invocation
	}
	last := ""
	if len(of) == 0 {
		r, _ := d.readExit(w.arg("--named-volume"))
		last = lastSave(w, r, guarded(v.id))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	v.limit = w.unsavedLimit()
	if len(of) == 0 {
		v.exposed.ended(now, last)
		return
	}
	if run == "" {
		return // it is on its way
	}
	v.exposed.runs(now, run)
	if v.asking || now.Sub(v.asked) < unsavedEvery {
		return
	}
	v.asking, v.asked = true, now
	go func() {
		s, err := askStatus(context.Background(), w)
		if err != nil {
			s.Unsaved = nil
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		v.asking = false
		v.exposed.answered(now, run, s.Unsaved)
	}()
}

// metrics is what a platform reads, in the text form of Prometheus. A volume whose
// age is not known has no seconds, which would look like a healthy number.
func (l List) metrics(w io.Writer) {
	put := func(name, help string, line func(View)) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name)
		for _, v := range l.Volumes {
			if v.Unsaved != nil {
				line(v)
			}
		}
	}
	const seconds, alarm, state = "swblock_unsaved_seconds", "swblock_unsaved_alarm", "swblock_unsaved_state"
	put(seconds, "Seconds since nothing was unsaved, at most; absent when not known.", func(v View) {
		if v.Unsaved.Bound != "not_known" {
			fmt.Fprintf(w, "%s{volume=%q} %d\n", seconds, v.ID, v.Unsaved.Seconds)
		}
	})
	put(alarm, "1: unsaved, or not known, for longer than the limit.", func(v View) {
		on := 0
		if v.Unsaved.Alarm {
			on = 1
		}
		fmt.Fprintf(w, "%s{volume=%q} %d\n", alarm, v.ID, on)
	})
	put(state, "1 for the state that the volume is in.", func(v View) {
		for _, s := range []string{"saved", "within", "over", "stopped", "not_known"} {
			on := 0
			if v.Unsaved.State == s {
				on = 1
			}
			fmt.Fprintf(w, "%s{volume=%q,state=%q} %d\n", state, v.ID, s, on)
		}
	})
}
