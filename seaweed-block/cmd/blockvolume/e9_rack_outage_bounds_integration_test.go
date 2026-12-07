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

// A write probe whose dial hangs (TEST-NET-1, RFC 5737: no host answers,
// where the network does not refuse it at once) ends at its bound, not
// after the dial's own 5 s, and not after the handshake's.
func TestE9WriteProbeReturnsAtItsBound(t *testing.T) {
	t0 := time.Now()
	r := e9WriteProbeAt("192.0.2.1:4420", 300*time.Millisecond)
	if took := time.Since(t0); took > 600*time.Millisecond {
		t.Fatalf("probe %q after %s; want it ended by its 300ms bound", r, took)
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
