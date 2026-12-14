package main_test

import (
	"errors"
	"regexp"
	"strings"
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

// errBindTaken is a start that failed because one of the addresses the
// harness drew for it was taken before the daemon bound it.
var errBindTaken = errors.New("a harness-chosen port was taken before the daemon bound it")

// bindTakenRe is Go's net error for a listener whose bind found the address
// in use, ending its log line: "listen tcp <addr>: bind: address already in
// use". A dial, a quoted copy inside other text, or anything after it on the
// line does not match.
var bindTakenRe = regexp.MustCompile(`(?:^|[\s:])listen tcp (\S+): bind: address already in use$`)

// bindTakenOn reports the drawn address whose listener bind failed with
// EADDRINUSE in log, if any: only an exact listener-bind error, and only on
// one of drawn (this attempt's own addresses). Anything else is not a taken
// port, so the caller fails as it would without a retry.
func bindTakenOn(log string, drawn []string) (string, bool) {
	for _, l := range strings.Split(log, "\n") {
		m := bindTakenRe.FindStringSubmatch(strings.TrimRight(l, "\r"))
		if m == nil {
			continue
		}
		for _, a := range drawn {
			if m[1] == a {
				return a, true
			}
		}
	}
	return "", false
}

// startWithBindRetry starts a daemon and waits for it; when the start
// reports errBindTaken, it asks for fresh ports and starts once more. first
// is the first attempt's error when it was retried (kept for the report);
// err is the answer that stands. Any other answer, and a second
// errBindTaken, is returned as it is.
func startWithBindRetry(start func(attempt int) error, freshPorts func()) (first, err error) {
	err = start(1)
	if !errors.Is(err, errBindTaken) {
		return nil, err
	}
	first = err
	freshPorts()
	return first, start(2)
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

func TestBindTakenOnOnlyThisAttemptsListener(t *testing.T) {
	drawn := []string{"127.0.0.1:11230", "127.0.0.1:11231", "127.0.0.1:11232", "127.0.0.1:11233"}
	for _, c := range []struct {
		name, log string
		addr      string
		taken     bool
	}{
		{"a drawn listener's bind", "2026/12/02 05:01:02 blockvolume: status listener: listen tcp 127.0.0.1:11230: bind: address already in use", "127.0.0.1:11230", true},
		{"the bare net error", "listen tcp 127.0.0.1:11233: bind: address already in use", "127.0.0.1:11233", true},
		{"a CRLF line", "listen tcp 127.0.0.1:11231: bind: address already in use\r", "127.0.0.1:11231", true},
		{"another port", "listen tcp 127.0.0.1:11299: bind: address already in use", "", false},
		{"another host, same port", "listen tcp 0.0.0.0:11230: bind: address already in use", "", false},
		{"a dial", "dial tcp 127.0.0.1:11230: connect: address already in use", "", false},
		{"quoted inside other text", `retry: err="listen tcp 127.0.0.1:11230: bind: address already in use"`, "", false},
		{"more after it", "listen tcp 127.0.0.1:11230: bind: address already in use; retrying", "", false},
		{"the words alone", "address already in use", "", false},
		{"udp", "listen udp 127.0.0.1:11230: bind: address already in use", "", false},
		{"nothing", "blockvolume: volume v2 adopted as PRIMARY at r2@1", "", false},
	} {
		addr, taken := bindTakenOn("first line\n"+c.log+"\nlast line", drawn)
		if addr != c.addr || taken != c.taken {
			t.Fatalf("%s: (%q, %v); want (%q, %v)", c.name, addr, taken, c.addr, c.taken)
		}
	}
}

func TestStartWithBindRetry(t *testing.T) {
	other := errors.New("exited before logging adoption")
	taken := func(n int) error { return errors.Join(errBindTaken, errors.New("attempt "+string(rune('0'+n)))) }
	for _, c := range []struct {
		name     string
		answers  []error
		first    bool
		want     error
		attempts []int
		freshCnt int
	}{
		{"ok at once", []error{nil}, false, nil, []int{1}, 0},
		{"another failure is not retried", []error{other}, false, other, []int{1}, 0},
		{"a taken port, then ok", []error{taken(1), nil}, true, nil, []int{1, 2}, 1},
		{"a taken port twice: the second answer stands", []error{taken(1), taken(2)}, true, errBindTaken, []int{1, 2}, 1},
		{"a taken port, then another failure", []error{taken(1), other}, true, other, []int{1, 2}, 1},
	} {
		var attempts []int
		fresh := 0
		first, err := startWithBindRetry(func(a int) error { attempts = append(attempts, a); return c.answers[a-1] }, func() { fresh++ })
		if (first != nil) != c.first || (c.first && !errors.Is(first, errBindTaken)) {
			t.Fatalf("%s: first=%v", c.name, first)
		}
		if !errors.Is(err, c.want) || (c.want == nil && err != nil) || fresh != c.freshCnt || len(attempts) != len(c.attempts) {
			t.Fatalf("%s: err=%v attempts=%v fresh=%d", c.name, err, attempts, fresh)
		}
		for i, a := range c.attempts {
			if attempts[i] != a {
				t.Fatalf("%s: attempts %v, want %v", c.name, attempts, c.attempts)
			}
		}
	}
}
