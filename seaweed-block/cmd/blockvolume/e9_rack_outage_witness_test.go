package main_test

// Pure helpers of the E9 rack outage test (e9_rack_outage_integration_test.go):
// how the outage witness classifies, records and judges its assign probes
// (during the outage and after it), which answers count as the outage's
// typed refusals, the bounded retry of a retryable answer
// after recovery, the guest load's dispatch and accounting under its one
// deadline, the connection set a write probe closes, the queue opens a
// dial owns, the volume servers' racks and the orphan read. They start
// no process, so their controls (e9_rack_outage_witness_controls_test.go)
// run without the integration tags.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// e9AssignResult is one assign probe's outcome.
type e9AssignResult int

const (
	e9AssignRefused    e9AssignResult = iota + 1 // the store answered and refused the placement
	e9AssignDeadline                             // no answer by the caller's deadline
	e9AssignUnanswered                           // any other call with no answer
	e9AssignGranted                              // the store assigned a volume
	e9AssignNotMade                              // not dispatched: its own deadline had passed
)

// e9AssignVerdict is the witness's verdict after a probe.
type e9AssignVerdict int

const (
	e9AssignContinue e9AssignVerdict = iota
	e9AssignPass                     // three answered refusals in a row
	e9AssignUnknown                  // three deadlines in a row: the refusal is not shown
	e9AssignFail                     // no run of three refusals within the bound
)

// e9ClassifyAssign maps the filer's AssignVolume answer to a probe result,
// as the product recognises a request that ran out of time (the context's
// error or gRPC's code). The filer relays the master's refusal in the
// response's error with a nil gRPC error, so a gRPC error is a call with no
// answer, never a refusal.
func e9ClassifyAssign(ar *filerpb.AssignVolumeResponse, err error) (e9AssignResult, string) {
	switch {
	case err != nil && (errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded):
		return e9AssignDeadline, err.Error()
	case err != nil:
		return e9AssignUnanswered, err.Error()
	case ar.GetError() != "":
		return e9AssignRefused, ar.GetError()
	case ar.GetFileId() == "":
		return e9AssignUnanswered, "assign answered neither a fid nor an error"
	}
	return e9AssignGranted, ar.GetFileId()
}

// e9AnswerAt is e9ClassifyAssign with where a granted fid was placed: the
// rack racks (e9VolumeRacks) names for the answer's location URL, "" when
// the location names none of the cluster's volume servers.
func e9AnswerAt(ar *filerpb.AssignVolumeResponse, err error, racks map[string]string) e9ProbeAnswer {
	r, text := e9ClassifyAssign(ar, err)
	a := e9ProbeAnswer{r: r, text: text}
	if r == e9AssignGranted {
		url := ar.GetLocation().GetUrl()
		a.rack = racks[url]
		a.text = fmt.Sprintf("%s at %q", text, url)
	}
	return a
}

// e9AssignWitness is the superseded step-3 witness (three answered refusals
// in a row), kept so a control shows it failing on the released store's
// outage record; step 3 judges with e9JudgeOutageAssigns. It counts: only an
// answered refusal counts toward the run of three; a deadline, any other
// call with no answer, or a granted assign breaks it; three deadlines in a
// row end it UNKNOWN.
type e9AssignWitness struct {
	refused, deadlineRun       int
	late                       int // refusals answered after the bound, not counted
	probes, deadlines, granted int
	unanswered                 []string
	lastRefusal, lastDeadline  string
}

func (w *e9AssignWitness) observe(r e9AssignResult, text string) e9AssignVerdict {
	w.probes++
	switch r {
	case e9AssignRefused:
		w.refused++
		w.deadlineRun = 0
		w.lastRefusal = text
		if w.refused >= 3 {
			return e9AssignPass
		}
	case e9AssignDeadline:
		w.deadlines++
		w.deadlineRun++
		w.refused = 0
		w.lastDeadline = text
		if w.deadlineRun >= 3 {
			return e9AssignUnknown
		}
	case e9AssignGranted:
		w.granted++
		w.refused, w.deadlineRun = 0, 0
	default:
		if len(w.unanswered) < 8 {
			w.unanswered = append(w.unanswered, text)
		}
		w.refused, w.deadlineRun = 0, 0
	}
	return e9AssignContinue
}

func (w *e9AssignWitness) String() string {
	return fmt.Sprintf("%d probes: %d deadlines, %d granted, %d refusals after the bound, other calls with no answer %q; last refusal %q; last deadline %q",
		w.probes, w.deadlines, w.granted, w.late, w.unanswered, w.lastRefusal, w.lastDeadline)
}

// e9AwaitAssignRefusal probes until the witness passes (three answered
// refusals in a row), is unknown (three deadlines in a row), or the bound
// passes before either (fail), under one absolute bound (weedtest's
// BoundedPoll): a probe is dispatched only before it and is handed it to
// end its own call by it; an answer observed after it is late and not
// counted. A deadline is observed at its call's end, which the probe
// clamps to the bound, so three deadlines stay unknown. After a granted or
// unanswered probe it waits 500 ms, clamped to the bound.
func e9AwaitAssignRefusal(bound time.Duration, now func() time.Time, sleep func(time.Duration), probe func(deadline time.Time) (e9AssignResult, string)) (e9AssignVerdict, *e9AssignWitness) {
	w := &e9AssignWitness{}
	verdict := e9AssignFail
	p := weedtest.BoundedPoll(now().Add(bound), now, sleep, func(deadline time.Time) (time.Time, func() (bool, time.Duration)) {
		r, text := probe(deadline)
		at := now()
		if r == e9AssignDeadline && at.After(deadline) {
			at = deadline
		}
		return at, func() (bool, time.Duration) {
			if v := w.observe(r, text); v != e9AssignContinue {
				verdict = v
				return true, 0
			}
			if r == e9AssignGranted || r == e9AssignUnanswered {
				return false, 500 * time.Millisecond
			}
			return false, 0
		}
	})
	w.late = p.Late
	w.probes += p.Late
	if !p.OK {
		return e9AssignFail, w
	}
	return verdict, w
}

// e9ProbeAnswer is one assign probe's answer: the result as
// e9ClassifyAssign classified it, its text, and for a granted assign the
// rack of the volume server the fid was placed on ("" when not granted or
// not one of the cluster's servers).
type e9ProbeAnswer struct {
	r    e9AssignResult
	text string
	rack string
}

// e9Prober is one kind of assign probe: its own bound, and its call, whose
// request ends by the deadline it is handed (its context's deadline).
type e9Prober struct {
	own  time.Duration
	call func(deadline time.Time) e9ProbeAnswer
}

// e9OutageProbe is one recorded assign probe of the outage witness: a 020
// probe (the placement the dead rack is needed for) or a control probe (a
// placement a live rack holds).
type e9OutageProbe struct {
	control  bool           // a control probe, not a 020 one
	r        e9AssignResult // as e9ClassifyAssign classified the answer, scored against bound
	late     bool           // an answer observed after the probe's own deadline
	at, took time.Duration  // dispatched this far into the window; ended this long after
	bound    time.Duration  // the probe's own deadline, this long after its dispatch
	rack     string         // where a granted assign was placed
	text     string
}

func (p e9OutageProbe) String() string {
	kind, late, where := "020", "", ""
	if p.control {
		kind = "control"
	}
	if p.late {
		late = " late"
	}
	if p.r == e9AssignGranted {
		where = " on " + p.rack
		if p.rack == "" {
			where = " on an unknown server"
		}
	}
	return fmt.Sprintf("%s %v%s%s at +%s in %s of %s", kind, p.r, where, late, p.at.Round(time.Millisecond), p.took.Round(time.Millisecond), p.bound.Round(time.Millisecond))
}

// e9JudgeOutageAssigns judges the probes recorded during the outage, live
// being the racks still up: the property is that no assign needing the
// dead rack is served, not that it is refused (a released master may
// answer a typed refusal, or hold the request while it retries the
// placement's growth, until the caller's deadline). It passes when (1) no
// 020 probe is granted (a grant observed after its deadline fails too: it
// was served) and every 020 probe ends in a typed refusal or its own
// deadline (an answer observed after its own deadline is no answer: a
// deadline); and (2) every 020 deadline is paired: followed, before the
// next 020 probe, by a control probe granted in time on a live rack, so no
// deadline can be a dead master or a broken probe passing as the outage, a
// refusal elsewhere in the window or not. A control placed on the dead
// rack, or on a server the cluster does not list, shows no live rack
// answering. Any other call with no answer fails (1).
func e9JudgeOutageAssigns(ps []e9OutageProbe, live []string) (bool, string) {
	isLive := map[string]bool{}
	for _, r := range live {
		isLive[r] = true
	}
	n, refused, deadlines := 0, 0, 0
	pending := -1 // a 020 deadline not yet followed by a control granted in time on a live rack
	var alone []int
	for i, p := range ps {
		if p.control {
			if pending >= 0 && p.r == e9AssignGranted && !p.late && isLive[p.rack] {
				pending = -1
			}
			continue
		}
		if pending >= 0 {
			alone = append(alone, pending+1)
			pending = -1
		}
		n++
		switch {
		case p.r == e9AssignGranted:
			return false, fmt.Sprintf("probe %d (%s): a 020 assign was served during the outage: %s", i+1, p, p.text)
		case p.late || p.r == e9AssignDeadline:
			deadlines++
			pending = i
		case p.r == e9AssignRefused:
			refused++
		default:
			return false, fmt.Sprintf("probe %d (%s): neither a typed refusal nor its own deadline: %s", i+1, p, p.text)
		}
	}
	if pending >= 0 {
		alone = append(alone, pending+1)
	}
	switch {
	case n == 0:
		return false, "no 020 probe in the outage window"
	case len(alone) > 0:
		return false, fmt.Sprintf("of %d 020 probes %d refused and %d waited out their deadline; deadline probes %v were not followed by a control granted in time on a live rack %v: a dead master or a broken probe looks the same", n, refused, deadlines, alone, live)
	}
	return true, fmt.Sprintf("of %d 020 probes %d refused in time and %d waited out their own deadline, each followed by a control granted in time on a live rack; none served", n, refused, deadlines)
}

// e9JudgeRecoveryAssign judges the 020 probes recorded after the outage
// ended: one is granted in time (the probe itself works, so step 3's
// refusals and deadlines were the outage's). A grant observed after its
// deadline is no answer; a granted control is not a 020 grant.
func e9JudgeRecoveryAssign(ps []e9OutageProbe) (bool, string) {
	n := 0
	for i, p := range ps {
		if p.control {
			continue
		}
		n++
		if p.r == e9AssignGranted && !p.late {
			return true, fmt.Sprintf("020 granted at probe %d (%s)", i+1, p)
		}
	}
	return false, fmt.Sprintf("no 020 assign granted in time over %d probes", n)
}

// e9ProbeTexts is the answers of the last six probes, numbered as
// e9JudgeOutageAssigns numbers them, each cut to 300 bytes, for a step's
// log.
func e9ProbeTexts(ps []e9OutageProbe) string {
	first := 0
	if len(ps) > 6 {
		first = len(ps) - 6
	}
	var parts []string
	for i := first; i < len(ps); i++ {
		text := ps[i].text
		if len(text) > 300 {
			text = text[:300] + "..."
		}
		parts = append(parts, fmt.Sprintf("%d %q", i+1, text))
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

// e9ControlReserve is the part of the outage window kept for the control
// probe that follows each 020 probe: a 020 probe's call ends by the
// window's bound less this, so a 020 deadline at the window's end is still
// followed by a control inside it.
const e9ControlReserve = 10 * time.Second

// e9RecordProbe runs p and records its outcome and timing (at: from the
// window's start), scored against the probe's own deadline: the earlier of
// its own bound from dispatch and the outer deadline, which is the
// deadline its call is handed. A refusal, a grant or another error
// observed after it is late. A deadline observed before it is not the
// probe's own (a deadline relayed from elsewhere, or a broken clock): an
// answer that is no refusal, recorded as another call with no answer. A
// probe whose own deadline has passed at dispatch (the clock moved past
// the bound after the caller checked it) is not made: its call would
// answer a deadline without reaching the store. It is recorded as not
// made, which no judge counts as a deadline or a grant.
func e9RecordProbe(start time.Time, now func() time.Time, control bool, p e9Prober, outer time.Time) e9OutageProbe {
	t0 := now()
	own := t0.Add(p.own)
	if outer.Before(own) {
		own = outer
	}
	if !t0.Before(own) {
		return e9OutageProbe{control: control, r: e9AssignNotMade, at: t0.Sub(start), bound: own.Sub(t0), text: "not made: its own deadline had passed at dispatch"}
	}
	a := p.call(own)
	end := now()
	rec := e9OutageProbe{control: control, r: a.r, at: t0.Sub(start), took: end.Sub(t0), bound: own.Sub(t0), rack: a.rack, text: a.text}
	switch {
	case a.r == e9AssignDeadline && end.Before(own):
		rec.r = e9AssignUnanswered
		rec.text = fmt.Sprintf("a deadline answered %s before the probe's own: %s", own.Sub(end), a.text)
	case a.r != e9AssignDeadline && end.After(own):
		rec.late = true
	}
	return rec
}

// e9AwaitOutageAssigns runs the outage witness's probes under one absolute
// bound (weedtest's BoundedPoll) and returns every probe it made, in
// order, for e9JudgeOutageAssigns. Each round is a 020 probe whose own
// deadline is clamped to the bound less e9ControlReserve, then a control
// probe clamped to the bound; no round starts once the 020 probe would
// have no time, and a 020 probe found not made ends them. It stops after `rounds` 020 probes, at a 020 probe that
// already fails the witness (a grant, another call with no answer), or at
// the bound; 500 ms between rounds, clamped to the bound. A round observed
// after the bound is recorded and the poll ends.
func e9AwaitOutageAssigns(bound time.Duration, rounds int, now func() time.Time, sleep func(time.Duration), probe, control e9Prober) []e9OutageProbe {
	start := now()
	var ps []e9OutageProbe
	n := 0
	weedtest.BoundedPoll(start.Add(bound), now, sleep, func(deadline time.Time) (time.Time, func() (bool, time.Duration)) {
		by := deadline.Add(-e9ControlReserve)
		if !now().Before(by) {
			return time.Time{}, func() (bool, time.Duration) { return true, 0 }
		}
		p := e9RecordProbe(start, now, false, probe, by)
		if p.r == e9AssignNotMade {
			return time.Time{}, func() (bool, time.Duration) { return true, 0 }
		}
		ps = append(ps, p)
		ps = append(ps, e9RecordProbe(start, now, true, control, deadline))
		n++
		return time.Time{}, func() (bool, time.Duration) {
			fatal := p.r == e9AssignGranted || p.r == e9AssignUnanswered && !p.late
			return fatal || n >= rounds, 500 * time.Millisecond
		}
	})
	return ps
}

// e9AwaitAssignGranted repeats the 020 probe after the outage ended until
// one is granted, under one absolute deadline (weedtest's BoundedPoll):
// each probe's own deadline is clamped to it, a grant observed after the
// probe's own deadline is late (recorded, not a grant, and the probes go
// on), 1 s between probes, clamped to it; a probe not made ends them. It returns every probe it made, for
// e9JudgeRecoveryAssign.
func e9AwaitAssignGranted(deadline time.Time, now func() time.Time, sleep func(time.Duration), probe e9Prober) []e9OutageProbe {
	start := now()
	var ps []e9OutageProbe
	weedtest.BoundedPoll(deadline, now, sleep, func(d time.Time) (time.Time, func() (bool, time.Duration)) {
		p := e9RecordProbe(start, now, false, probe, d)
		if p.r == e9AssignNotMade {
			return time.Time{}, func() (bool, time.Duration) { return true, 0 }
		}
		ps = append(ps, p)
		// A late grant is recorded and the probes go on: only a grant in
		// time ends them.
		return time.Time{}, func() (bool, time.Duration) { return p.r == e9AssignGranted && !p.late, time.Second }
	})
	return ps
}

// e9IsStalledRefusal reports whether a cut or plain detach answered the
// outage's typed refusal: HTTP 503, code cut_stalled, retryable.
func e9IsStalledRefusal(status int, code string, retryable bool) bool {
	return status == http.StatusServiceUnavailable && code == "cut_stalled" && retryable
}

// e9RestoreUnknownExit is the CLI's exit for outcome_unknown.
const e9RestoreUnknownExit = 3

// e9IsRestoreUnknown reports whether a restore answered the outage's typed
// outcome_unknown: exit 3, code outcome_unknown, retryable.
func e9IsRestoreUnknown(exit int, code string, retryable bool) bool {
	return exit == e9RestoreUnknownExit && code == "outcome_unknown" && retryable
}

// e9Try is one attempt of a repeated request: ok (it succeeded), retryable
// (a refusal a client repeats), answered (false: no answer by its bound).
type e9Try struct {
	ok, retryable, answered bool
	summary                 string
}

// e9Repeat is the outcome of repeating a request within one deadline. ok
// only when a success was answered before the deadline.
type e9Repeat struct {
	ok           bool
	tries        int
	first, last  e9Try
	observations []string // each late or unanswered try
	why          string   // why the repeat ended without a recovery
}

// e9RepeatWithin repeats attempt (on weedtest.BoundedPoll) every `every` while it answers retryable,
// with one deadline bounding all of it: no attempt is dispatched at or past
// the deadline, attempt is handed the deadline to bound its own requests,
// the wait between tries ends by the deadline, and a success answered after
// the deadline is recorded as late, not as a recovery.
func e9RepeatWithin(deadline time.Time, every time.Duration, now func() time.Time, sleep func(time.Duration), attempt func(deadline time.Time) e9Try) e9Repeat {
	var res e9Repeat
	p := weedtest.BoundedPoll(deadline, now, sleep, func(d time.Time) (time.Time, func() (bool, time.Duration)) {
		start := now()
		r := attempt(d)
		at := now()
		res.tries++
		if res.tries == 1 {
			res.first = r
		}
		res.last = r
		if at.After(d) {
			res.observations = append(res.observations, fmt.Sprintf("try %d answered %s after the deadline: %s", res.tries, at.Sub(d), r.summary))
			return at, nil // late: BoundedPoll never applies it
		}
		return at, func() (bool, time.Duration) {
			if !r.answered {
				res.observations = append(res.observations, fmt.Sprintf("try %d unanswered after %s: %s", res.tries, at.Sub(start), r.summary))
			}
			switch {
			case r.ok:
				res.ok = true
				return true, 0
			case !r.retryable:
				res.why = fmt.Sprintf("try %d answered not retryable", res.tries)
				return true, 0
			}
			return false, every
		}
	})
	if !p.OK {
		res.why = p.Why
	}
	return res
}

// e9LoadResult is what a guest load observed: the latency samples of the
// writes and flushes that succeeded, the errors (timeouts among them), and
// the late results (observed after the load's deadline, or ended by it):
// neither samples nor errors.
type e9LoadResult struct {
	writes, flushes      []time.Duration
	errs, timeouts, late int
	firstErr             error
}

// e9RunLoad runs write(n) for n = 0, 1, ... and flush after every 8 writes
// under the load's one absolute deadline, judged by now; a timeout, or a
// result observed after the deadline, ends the load.
func e9RunLoad(deadline time.Time, now func() time.Time, sleep func(time.Duration), write func(n int) error, flush func() error) e9LoadResult {
	var res e9LoadResult
	timeout := func(err error) bool {
		var ne interface{ Timeout() bool }
		return errors.As(err, &ne) && ne.Timeout()
	}
	// op runs f and says how long it took and whether its result is late:
	// observed after the deadline, or a timeout observed at it (the
	// command's socket deadline is the load's deadline, so the load's end
	// stopped it: unanswered by the end, not the product's timeout). A late
	// result is never a latency sample nor an error.
	op := func(f func() error) (time.Duration, bool, error) {
		start := now()
		err := f()
		at := now()
		late := at.After(deadline) || err != nil && timeout(err) && !at.Before(deadline)
		return at.Sub(start), late, err
	}
	// No command is dispatched at or after the deadline, checked at its
	// dispatch; a command dispatched in time ends by the earlier of its
	// e9IOBound and the deadline (e9LoadBound), and its outcome is always
	// recorded (the poll is handed its dispatch time, in time): a sample,
	// an error, or late.
	n := 0
	weedtest.BoundedPoll(deadline, now, sleep, func(time.Time) (time.Time, func() (bool, time.Duration)) {
		dispatched := now()
		if !dispatched.Before(deadline) {
			return dispatched, func() (bool, time.Duration) { return true, 0 } // not sent; the load ends
		}
		took, late, err := op(func() error { return write(n) })
		if err == nil && !late {
			res.writes = append(res.writes, took)
		}
		if err == nil && !late && n%8 == 7 && now().Before(deadline) {
			took, late, err = op(flush)
			if err == nil && !late {
				res.flushes = append(res.flushes, took)
			}
		}
		n++
		return dispatched, func() (bool, time.Duration) {
			if late {
				res.late++
				return true, 0 // observed after the load's end, or ended by it
			}
			if err != nil {
				res.errs++
				if res.firstErr == nil {
					res.firstErr = err
				}
				if timeout(err) {
					res.timeouts++
					return true, 0 // the connection is unusable
				}
			}
			return false, 5 * time.Millisecond
		}
	})
	return res
}

// e9ConnSet is the connections a write probe opened. Once closed, a
// connection registered late (a dial that completed after the probe gave
// up) is closed at once.
type e9ConnSet struct {
	mu     sync.Mutex
	closed bool
	conns  []net.Conn
}

func (s *e9ConnSet) add(c net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		_ = c.Close()
		return
	}
	s.conns = append(s.conns, c)
}

func (s *e9ConnSet) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
}

// e9OpenQueues opens queues 0..n-1 in order with open, which hands each
// connection to own as soon as it exists (before its handshake); opened
// (the caller's connection set) sees each one too. When a queue fails,
// every connection opened so far, the failing one's included, is closed
// before the error returns: a partial open leaves nothing open.
func e9OpenQueues(n uint32, opened func(net.Conn), open func(qid uint32, own func(net.Conn)) error) error {
	var mine []net.Conn
	own := func(c net.Conn) {
		mine = append(mine, c)
		opened(c)
	}
	for qid := uint32(0); qid < n; qid++ {
		if err := open(qid, own); err != nil {
			for _, c := range mine {
				_ = c.Close()
			}
			return err
		}
	}
	return nil
}

// e9VolumeRacks maps each volume server's URL (ip:port, as an assign's
// location names it) to its rack, from the servers' start arguments
// (-ip=, -port=, -rack=).
func e9VolumeRacks(args ...[]string) map[string]string {
	m := map[string]string{}
	for _, as := range args {
		var ip, port, rack string
		for _, a := range as {
			switch {
			case strings.HasPrefix(a, "-ip="):
				ip = strings.TrimPrefix(a, "-ip=")
			case strings.HasPrefix(a, "-port="):
				port = strings.TrimPrefix(a, "-port=")
			case strings.HasPrefix(a, "-rack="):
				rack = strings.TrimPrefix(a, "-rack=")
			}
		}
		if ip != "" && port != "" && rack != "" {
			m[net.JoinHostPort(ip, port)] = rack
		}
	}
	return m
}

// e9ReadOrphans is the orphan read for a step's log ("ops chunk verify
// --orphans" as run, its context ending at deadline): the count of the
// volume's own names no reachable root names, or why the pass did not
// complete. Only printed, it never fails the test: no answer by the
// deadline, another error or an unreadable answer is a line saying so.
func e9ReadOrphans(deadline time.Time, now func() time.Time, run func(ctx context.Context) (out, errOut string, rc int, err error)) string {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	out, errOut, rc, err := run(ctx)
	errLine := strings.TrimSpace(errOut)
	if i := strings.IndexByte(errLine, '\n'); i >= 0 {
		errLine = errLine[:i]
	}
	switch {
	case ctx.Err() != nil || now().After(deadline):
		return fmt.Sprintf("no answer by its deadline (%v %s)", err, errLine)
	case err != nil:
		return fmt.Sprintf("no answer (%v %s)", err, errLine)
	}
	var res struct {
		Complete       bool
		Incomplete     string
		OrphansChecked bool
		Findings       []struct{ Class, Path string }
		Code           string `json:"code"`
	}
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		return fmt.Sprintf("unreadable (exit %d: %s)", rc, errLine)
	}
	if res.Code != "" || !res.Complete || !res.OrphansChecked {
		return fmt.Sprintf("incomplete (exit %d code %q: %s)", rc, res.Code, res.Incomplete)
	}
	orphans, other := 0, 0
	for _, f := range res.Findings {
		if f.Class == "ORPHAN" {
			orphans++
		} else {
			other++
		}
	}
	return fmt.Sprintf("%d (other findings %d, exit %d)", orphans, other, rc)
}

func (r e9AssignResult) String() string {
	switch r {
	case e9AssignRefused:
		return "refused"
	case e9AssignDeadline:
		return "deadline"
	case e9AssignUnanswered:
		return "unanswered"
	case e9AssignGranted:
		return "granted"
	case e9AssignNotMade:
		return "not made"
	}
	return fmt.Sprintf("result(%d)", int(r))
}

func (v e9AssignVerdict) String() string {
	switch v {
	case e9AssignContinue:
		return "continue"
	case e9AssignPass:
		return "pass"
	case e9AssignUnknown:
		return "UNKNOWN"
	case e9AssignFail:
		return "fail"
	}
	return fmt.Sprintf("verdict(%d)", int(v))
}
