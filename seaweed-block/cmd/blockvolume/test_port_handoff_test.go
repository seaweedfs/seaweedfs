package main_test

import (
	"errors"
	"testing"
)

// handoffRange is the range [lo, hi) a harness-chosen daemon port is drawn
// from: [10000, 20000), cut at the host's ephemeral range when that starts
// lower, so an outgoing connection's source port cannot take a port between
// the free check and the daemon's bind. ok is false when nothing is left.
func handoffRange(ephemeralLo int) (lo, hi int, ok bool) {
	lo, hi = 10000, 20000
	if ephemeralLo < hi {
		hi = ephemeralLo
	}
	return lo, hi, hi > lo
}

// errBindTaken is a start that failed because a harness-chosen port was
// taken before the daemon bound it.
var errBindTaken = errors.New("a harness-chosen port was taken before the daemon bound it")

// startWithBindRetry starts a daemon and waits for it; when the start
// reports errBindTaken, it asks for fresh ports and starts once more. Any
// other answer, and a second errBindTaken, is returned as it is.
func startWithBindRetry(start func() error, freshPorts func()) (retried bool, err error) {
	err = start()
	if !errors.Is(err, errBindTaken) {
		return false, err
	}
	freshPorts()
	return true, start()
}

func TestHandoffRangeStaysBelowTheEphemeralRange(t *testing.T) {
	for _, c := range []struct {
		eph, lo, hi int
		ok          bool
	}{
		{32768, 10000, 20000, true}, // the Linux default: the whole range
		{20000, 10000, 20000, true},
		{15000, 10000, 15000, true}, // a host whose ephemeral range starts low: cut there
		{10001, 10000, 10001, true},
		{10000, 10000, 10000, false}, // nothing left
		{1024, 10000, 1024, false},
	} {
		lo, hi, ok := handoffRange(c.eph)
		if lo != c.lo || hi != c.hi || ok != c.ok {
			t.Fatalf("ephemeral from %d: [%d, %d) ok=%v; want [%d, %d) ok=%v", c.eph, lo, hi, ok, c.lo, c.hi, c.ok)
		}
	}
}

func TestStartWithBindRetry(t *testing.T) {
	other := errors.New("exited before logging adoption")
	for _, c := range []struct {
		name     string
		answers  []error
		retried  bool
		want     error
		starts   int
		freshCnt int
	}{
		{"ok at once", []error{nil}, false, nil, 1, 0},
		{"another failure is not retried", []error{other}, false, other, 1, 0},
		{"a taken port, then ok", []error{errBindTaken, nil}, true, nil, 2, 1},
		{"a taken port twice: the second answer stands", []error{errBindTaken, errBindTaken}, true, errBindTaken, 2, 1},
		{"a taken port, then another failure", []error{errBindTaken, other}, true, other, 2, 1},
	} {
		starts, fresh := 0, 0
		retried, err := startWithBindRetry(func() error { e := c.answers[starts]; starts++; return e }, func() { fresh++ })
		if retried != c.retried || !errors.Is(err, c.want) || (c.want == nil && err != nil) || starts != c.starts || fresh != c.freshCnt {
			t.Fatalf("%s: retried=%v err=%v starts=%d fresh=%d", c.name, retried, err, starts, fresh)
		}
	}
}
