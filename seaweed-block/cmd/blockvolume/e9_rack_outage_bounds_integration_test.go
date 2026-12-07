//go:build subprocess && chunkstore_integration

package main_test

// Controls of the E9 rack outage test's own bounds: a snapshot answer, a
// write probe and a guest command each end by their bound. No product
// process is started: a local server or listener stands in for the holder.

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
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

// deadlineConn records the deadline last set on it.
type deadlineConn struct {
	net.Conn
	deadline time.Time
}

func (c *deadlineConn) SetDeadline(t time.Time) error { c.deadline = t; return nil }

// An initiator with a command bound sets it on each I/O command, not the
// longer default; one without keeps the default.
func TestNVMeIOCommandBound(t *testing.T) {
	bounded := &deadlineConn{}
	c := &nvmeInitiator{io: bounded, ioBound: 2 * time.Second}
	t0 := time.Now()
	c.ioCmd(0x1, 0, 1)
	if left := bounded.deadline.Sub(t0); left > 2*time.Second+100*time.Millisecond {
		t.Fatalf("an I/O command of a 2s-bounded initiator got %s; want at most 2s", left)
	}
	plain := &deadlineConn{}
	d := &nvmeInitiator{io: plain}
	d.ioCmd(0x1, 0, 1)
	if left := plain.deadline.Sub(t0); left < nvmeIODeadline-time.Second {
		t.Fatalf("an I/O command without a bound got %s; want the default %s", left, nvmeIODeadline)
	}
}
