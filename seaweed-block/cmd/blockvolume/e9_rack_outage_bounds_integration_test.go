//go:build subprocess && chunkstore_integration

package main_test

// Controls of the E9 rack outage test's own bounds: a snapshot answer, a
// write probe and a guest command each end by their bound. No product
// process is started: a local server or listener stands in for the holder.

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A snapshot whose handle answers after the deadline has no answer within
// it: the late success does not count, and the call ends by the deadline.
func TestE9SnapshotByCountsNoAnswerAfterItsDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			w.Header().Set("Location", "/h")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"handle":"/h","state":"running"}`))
			return
		}
		select {
		case <-time.After(1500 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte(`{"state":"succeeded"}`))
	}))
	defer srv.Close()
	t0 := time.Now()
	a := e9SnapshotBy(t, strings.TrimPrefix(srv.URL, "http://"), "late", t0.Add(1200*time.Millisecond))
	if took := time.Since(t0); a.code != "no_answer" || took > 1500*time.Millisecond {
		t.Fatalf("answer %+v after %s; want no_answer by the 1.2s deadline", a, took)
	}
}

// A write probe against a listener that accepts and never answers its
// handshake ends by its deadline with no completion: a timeout, or a
// connection that answered after the deadline (late), never another
// outcome. The listener stops and its accept loop is joined before the
// connections it held are closed, so none accepted late is missed.
func TestE9WriteProbeReturnsAtItsBound(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var held []net.Conn
	accepted := make(chan struct{})
	go func() {
		defer close(accepted)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held = append(held, c) // accepted, never answered
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-accepted
		for _, c := range held {
			_ = c.Close()
		}
	})
	t0 := time.Now()
	r := e9WriteProbeAt(ln.Addr().String(), t0.Add(300*time.Millisecond))
	took := time.Since(t0)
	timedOut := r == "no answer by the deadline"
	late := strings.Contains(r, "after the deadline")
	if !(timedOut || late) || took > 600*time.Millisecond {
		t.Fatalf("probe %q after %s; want a timeout or a late answer, ended by its 300ms deadline", r, took)
	}
}

// e9Late makes every answer the E9 helpers observe late: e9Now reads an
// hour on, past any deadline a control sets.
func e9Late(t *testing.T) {
	old := e9Now
	e9Now = func() time.Time { return time.Now().Add(time.Hour) }
	t.Cleanup(func() { e9Now = old })
}

// A write probe's completion observed after its deadline is late, never a
// completion.
func TestE9WriteProbeLateCompletionIsNotACompletion(t *testing.T) {
	deadline := time.Now().Add(time.Minute)
	if r := e9ProbeResult(deadline, "completed"); r != "completed" {
		t.Fatalf("an answer in time: %q, want completed", r)
	}
	e9Late(t)
	if r := e9ProbeResult(deadline, "completed"); r == "completed" || !strings.Contains(r, "after the deadline") {
		t.Fatalf("an answer after the deadline: %q, want it late", r)
	}
}

// An admission answered after the deadline is no answer, on the snapshot's
// and the handle's first response as on every later read.
func TestE9FirstAnswerAfterTheDeadlineIsNoAnswer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/chunk/snapshot" {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"snapshot_exists","message":"x"}`))
			return
		}
		_, _ = w.Write([]byte(`{"code":"","message":"ok","cutID":"c1"}`))
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	e9Late(t)
	deadline := time.Now().Add(time.Minute)
	if a := e9SnapshotBy(t, addr, "s", deadline); a.code != "no_answer" {
		t.Errorf("snapshot admission answered after the deadline: %+v, want no_answer", a)
	}
	if a := e9HandleBy(t, addr, "/chunk/cut", map[string]any{"volumeID": "v1"}, deadline); a.code != "no_answer" {
		t.Errorf("cut admission answered after the deadline: %+v, want no_answer", a)
	}
}

// deadlineConn records the deadline last set on it, moved by skew (a
// defective command's deadline, for the check's control).
type deadlineConn struct {
	net.Conn
	deadline time.Time
	skew     time.Duration
}

func (c *deadlineConn) SetDeadline(t time.Time) error { c.deadline = t.Add(c.skew); return nil }

// nvmeIODeadlineFault runs one I/O command on c, whose connection is rec,
// and says why the deadline it set is not want from the command ("" when
// it is): it must lie between want after the instant before the call and
// want after the instant after it, so neither a past nor a longer deadline
// passes.
func nvmeIODeadlineFault(c *nvmeInitiator, rec *deadlineConn, want time.Duration) string {
	before := time.Now()
	c.ioCmd(0x1, 0, 1)
	after := time.Now()
	if lo, hi := before.Add(want), after.Add(want); rec.deadline.Before(lo) || rec.deadline.After(hi) {
		return fmt.Sprintf("an I/O command got a deadline %s on; want %s to %s", rec.deadline.Sub(before), want, hi.Sub(before))
	}
	return ""
}

// An initiator with a command bound sets it on each I/O command, not the
// longer default; one without keeps the default.
func TestNVMeIOCommandBound(t *testing.T) {
	bounded := &deadlineConn{}
	if f := nvmeIODeadlineFault(&nvmeInitiator{io: bounded, ioBound: 2 * time.Second}, bounded, 2*time.Second); f != "" {
		t.Errorf("a 2s-bounded initiator: %s", f)
	}
	plain := &deadlineConn{}
	if f := nvmeIODeadlineFault(&nvmeInitiator{io: plain}, plain, nvmeIODeadline); f != "" {
		t.Errorf("an initiator without a bound: %s", f)
	}
}

// The bound check's control: a deadline already past, or later than the
// bound, fails it, for a bounded initiator and for the default.
func TestNVMeIOCommandBoundRejectsADeadlineOffTheBound(t *testing.T) {
	for _, skew := range []time.Duration{-time.Hour, time.Hour} {
		bounded := &deadlineConn{skew: skew}
		if f := nvmeIODeadlineFault(&nvmeInitiator{io: bounded, ioBound: 2 * time.Second}, bounded, 2*time.Second); f == "" {
			t.Errorf("a 2s-bounded initiator's deadline moved %s passed the check", skew)
		}
		plain := &deadlineConn{skew: skew}
		if f := nvmeIODeadlineFault(&nvmeInitiator{io: plain}, plain, nvmeIODeadline); f == "" {
			t.Errorf("the default deadline moved %s passed the check", skew)
		}
	}
}

// e9HandleServer admits a snapshot (202, running) and a cut (202,
// in_progress) and answers each handle read with read(n, running), n
// counting the reads from 1; running is the body of a read that finds the
// operation still running (200 on a snapshot handle, 202 on a cut's). A
// handle read is a GET of /h or of /chunk/cut with cutID c1; any other
// request is 404, neither counted nor answered by read.
func e9HandleServer(t *testing.T, read func(n int64, w http.ResponseWriter, running func())) (string, *atomic.Int64) {
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/chunk/snapshot":
			w.Header().Set("Location", "/h")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"handle":"/h","state":"running"}`))
		case r.Method == http.MethodPost:
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"code":"in_progress","cutID":"c1"}`))
		case r.Method != http.MethodGet || r.URL.Path != "/h" && (r.URL.Path != "/chunk/cut" || r.URL.Query().Get("cutID") != "c1"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":"no_handle","message":"not the admitted operation"}`))
		default:
			read(reads.Add(1), w, func() {
				if r.URL.Path == "/h" {
					_, _ = w.Write([]byte(`{"state":"running"}`))
					return
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"code":"in_progress"}`))
			})
		}
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), &reads
}

// The handle reads repeat under the call's one deadline: an operation
// still running at the deadline is no answer, reached by the deadline after
// more than one read.
func TestE9HandleReadsEndByTheDeadline(t *testing.T) {
	addr, reads := e9HandleServer(t, func(_ int64, _ http.ResponseWriter, running func()) { running() })
	e9ReadsEndByTheDeadline(t, addr, reads)
}

// A handle read still in flight at the deadline is no answer too: the
// fixture holds the second read past the 2.5s deadline.
func TestE9HandleReadInFlightAtTheDeadlineIsNoAnswer(t *testing.T) {
	addr, reads := e9HandleServer(t, func(n int64, _ http.ResponseWriter, running func()) {
		if n == 2 {
			<-time.After(2 * time.Second)
		}
		running()
	})
	e9ReadsEndByTheDeadline(t, addr, reads)
}

// e9NoAnswerByTheDeadlineFault says why a call that ran to its 2.5s
// deadline, taking took, did not end in no_answer by it ("" when it did):
// the operation still running at the deadline, or a handle read still in
// flight then.
func e9NoAnswerByTheDeadlineFault(code, msg string, took time.Duration) string {
	byDeadline := strings.Contains(msg, "at the deadline") || strings.Contains(msg, "unanswered by the deadline")
	if code != "no_answer" || !byDeadline || took > 3*time.Second {
		return fmt.Sprintf("%s %q after %s; want no_answer at the 2.5s deadline", code, msg, took)
	}
	return ""
}

// e9ReadsEndByTheDeadline runs a snapshot and a cut against addr, whose
// operations never finish, under a 2.5s deadline each.
func e9ReadsEndByTheDeadline(t *testing.T, addr string, reads *atomic.Int64) {
	t.Helper()
	for _, c := range []struct {
		name string
		call func(deadline time.Time) (code, message string)
	}{
		{"snapshot", func(d time.Time) (string, string) { a := e9SnapshotBy(t, addr, "s", d); return a.code, a.message }},
		{"cut", func(d time.Time) (string, string) {
			a := e9HandleBy(t, addr, "/chunk/cut", map[string]any{"volumeID": "v1"}, d)
			return a.code, a.message
		}},
	} {
		reads.Store(0)
		t0 := time.Now()
		code, msg := c.call(t0.Add(2500 * time.Millisecond))
		if f := e9NoAnswerByTheDeadlineFault(code, msg, time.Since(t0)); f != "" {
			t.Errorf("%s: %s", c.name, f)
		}
		if n := reads.Load(); n < 2 {
			t.Errorf("%s: %d handle reads, want the read repeated", c.name, n)
		}
	}
}

// The fixture answers a handle read only for the operation it admitted
// (cut c1, snapshot /h): a read of another cut, of another route or by
// another method is 404 and not counted.
func TestE9HandleServerAnswersOnlyTheAdmittedOperation(t *testing.T) {
	addr, reads := e9HandleServer(t, func(_ int64, _ http.ResponseWriter, running func()) { running() })
	for _, c := range []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/chunk/cut?volumeID=v1&cutID=c2", http.StatusNotFound},
		{http.MethodGet, "/chunk/cut?volumeID=v1", http.StatusNotFound},
		{http.MethodGet, "/chunk/other?volumeID=v1&cutID=c1", http.StatusNotFound},
		{http.MethodPut, "/h", http.StatusNotFound},
		{http.MethodGet, "/chunk/cut?volumeID=v1&cutID=c1", http.StatusAccepted},
		{http.MethodGet, "/h", http.StatusOK},
	} {
		before := reads.Load()
		req, err := http.NewRequest(c.method, "http://"+addr+c.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		counted := reads.Load() - before
		if resp.StatusCode != c.want || (c.want == http.StatusNotFound) != (counted == 0) {
			t.Errorf("%s %s: HTTP %d, %d reads counted; want HTTP %d, counted only when answered", c.method, c.path, resp.StatusCode, counted, c.want)
		}
	}
}

// An answer a handle read gives in time is taken: a success, and a refusal
// of the handle read as a refusal.
func TestE9HandleReadsTakeTheAnswerInTime(t *testing.T) {
	addr, _ := e9HandleServer(t, func(n int64, w http.ResponseWriter, running func()) {
		if n%2 == 1 {
			running()
			return
		}
		_, _ = w.Write([]byte(`{"code":"","state":"succeeded","headGen":7}`))
	})
	deadline := time.Now().Add(time.Minute)
	if a := e9SnapshotBy(t, addr, "s", deadline); a.code != "ok" || a.state != "succeeded" {
		t.Errorf("snapshot: %+v, want succeeded", a)
	}
	if a := e9HandleBy(t, addr, "/chunk/cut", map[string]any{"volumeID": "v1"}, deadline); a.code != "ok" || a.headGen == nil || *a.headGen != 7 {
		t.Errorf("cut: %+v, want ok at HEAD gen 7", a)
	}

	refused, _ := e9HandleServer(t, func(_ int64, w http.ResponseWriter, _ func()) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":"no_handle","message":"gone"}`))
	})
	if a := e9SnapshotBy(t, refused, "s", deadline); a.state != "handle refused" || a.status != http.StatusNotFound {
		t.Errorf("snapshot: %+v, want the handle read refused (404)", a)
	}
}

// A handle answer read after the deadline is late: never taken, even a
// success, and the call says so.
func TestE9LateHandleAnswerIsNoAnswer(t *testing.T) {
	var late atomic.Bool
	old := e9Now
	e9Now = func() time.Time {
		if late.Load() {
			return time.Now().Add(time.Hour)
		}
		return time.Now()
	}
	t.Cleanup(func() { e9Now = old })
	addr, _ := e9HandleServer(t, func(_ int64, w http.ResponseWriter, _ func()) {
		late.Store(true) // the clock reads past the deadline from this answer on
		_, _ = w.Write([]byte(`{"code":"","state":"succeeded"}`))
	})
	deadline := time.Now().Add(time.Minute)
	if a := e9SnapshotBy(t, addr, "s", deadline); a.code != "no_answer" || !strings.Contains(a.message, "after the deadline") {
		t.Errorf("snapshot: %+v, want no_answer naming the late handle answer", a)
	}
	late.Store(false)
	if a := e9HandleBy(t, addr, "/chunk/cut", map[string]any{"volumeID": "v1"}, deadline); a.code != "no_answer" || !strings.Contains(a.message, "after the deadline") {
		t.Errorf("cut: %+v, want no_answer naming the late handle answer", a)
	}
}

// A write whose success is observed after the load's deadline is late:
// not a latency sample, and it ends the load.
func TestE9LoadExcludesALateWrite(t *testing.T) {
	clk := &e9LoadClock{cur: time.Unix(1000, 0)}
	deadline := clk.cur.Add(time.Second)
	sent := 0
	r := e9RunLoad(deadline, clk.now, clk.sleep, func(int) error { sent++; clk.cur = deadline.Add(time.Second); return nil }, func() error { return nil })
	if len(r.writes) != 0 || r.late != 1 || sent != 1 {
		t.Errorf("writes %v, late %d, %d sent; want no sample, one late, the load ended", r.writes, r.late, sent)
	}
}

// A flush whose success is observed after the load's deadline is not a
// latency sample.
func TestE9LoadExcludesALateFlush(t *testing.T) {
	clk := &e9LoadClock{cur: time.Unix(1000, 0)}
	deadline := clk.cur.Add(time.Second)
	sent := 0
	r := e9RunLoad(deadline, clk.now, clk.sleep, func(int) error { sent++; clk.cur = clk.cur.Add(time.Millisecond); return nil },
		func() error { clk.cur = deadline.Add(time.Second); return nil })
	if len(r.flushes) != 0 || r.late != 1 || len(r.writes) != 8 || sent != 8 {
		t.Errorf("flushes %v, %d write samples of %d sent, late %d; want no flush sample, the 8 writes, one late", r.flushes, len(r.writes), sent, r.late)
	}
}

// No flush is dispatched at or after the load's deadline; the write
// before it, answered by the deadline, still counts.
func TestE9LoadDispatchesNoFlushAtTheDeadline(t *testing.T) {
	clk := &e9LoadClock{cur: time.Unix(1000, 0)}
	deadline := clk.cur.Add(time.Second)
	sent, flushed := 0, 0
	r := e9RunLoad(deadline, clk.now, clk.sleep, func(n int) error {
		sent++
		clk.cur = clk.cur.Add(time.Millisecond)
		if n == 7 {
			clk.cur = deadline
		}
		return nil
	}, func() error { flushed++; return nil })
	if flushed != 0 || len(r.writes) != 8 || sent != 8 {
		t.Errorf("%d flushes, %d write samples of %d sent; want no flush and the 8 writes", flushed, len(r.writes), sent)
	}
}

// A write whose dispatch time is past the load's deadline is not sent, so
// every write sent has its outcome recorded, a timeout among them.
func TestE9LoadSendsNoWriteAfterTheDeadline(t *testing.T) {
	clk := &e9LoadClock{cur: time.Unix(1000, 0), step: time.Second} // each reading of the clock a second on
	deadline := clk.cur.Add(time.Nanosecond)
	sent := 0
	r := e9RunLoad(deadline, clk.now, clk.sleep, func(int) error { sent++; return e9TimeoutErr{} }, func() error { return nil })
	if sent != r.errs || sent != 0 {
		t.Errorf("%d writes sent after the deadline, %d errors recorded; want none sent, each one sent recorded", sent, r.errs)
	}
}

// Every guest command of a load ends by the load's one absolute deadline:
// its socket deadline is the earlier of e9IOBound from the command and the
// load's deadline, never a fresh e9IOBound past it.
func TestE9LoadCommandEndsByTheLoadDeadline(t *testing.T) {
	rec := &deadlineConn{}
	c := &nvmeInitiator{io: rec}
	deadline := time.Now().Add(time.Second)
	e9LoadBound(c, deadline)
	c.ioCmd(0x1, 0, 1)
	// The socket deadline is the load's deadline itself: a zero or past
	// deadline, or one set only when the load's cap applies, fails here.
	if !rec.deadline.Equal(deadline) {
		t.Errorf("a command dispatched 1s before the load's deadline got socket deadline %v, want the load's %v", rec.deadline, deadline)
	}
	far := &deadlineConn{}
	c = &nvmeInitiator{io: far}
	e9LoadBound(c, time.Now().Add(time.Hour))
	if f := nvmeIODeadlineFault(c, far, e9IOBound); f != "" {
		t.Errorf("a command far from the load's deadline: %s", f)
	}
}
