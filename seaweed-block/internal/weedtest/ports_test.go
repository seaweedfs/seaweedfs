//go:build linux

package weedtest

import (
	"errors"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// No port of a handed-out pair lies in the host's range for outgoing
// connections' source ports, where any connection could take it between the
// free check and weed's bind (a filer gRPC port in that range failed to bind
// on a shared runner, and its start waited 30 s for a port nothing served).
func TestWeedPairsAvoidTheEphemeralRange(t *testing.T) {
	lo, hi := EphemeralRange()
	used := map[int]bool{}
	for i := 0; i < 100; i++ {
		p := PickPair(t, used, "test")
		for _, q := range []int{p, p + 10000} {
			if q >= lo && q <= hi {
				t.Fatalf("pair %d/%d: port %d is in the ephemeral range %d-%d", p, p+10000, q, lo, hi)
			}
		}
	}
}

// answers is whether something accepts a connection at addr now.
func answers(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if err == nil {
		c.Close()
		return true
	}
	return false
}

// heldTestPort holds a port that no other process on the host is using, for
// a test of the hold itself. A shared runner runs other jobs, and any of them
// can serve or take a picked port: a candidate that answers before the hold,
// cannot be held, or answers after the hold belongs to another process, and is
// released and skipped. The hold ends when t ends.
func heldTestPort(t *testing.T, pick func() int) int {
	t.Helper()
	for i := 0; i < 8; i++ {
		p := pick()
		addr := net.JoinHostPort(host, strconv.Itoa(p))
		if answers(addr) {
			continue // another process serves it
		}
		release, err := TryHoldWithoutListening(p)
		if err != nil {
			continue // another process took it meanwhile
		}
		if answers(addr) {
			release() // another process serves it beside the hold
			continue
		}
		t.Cleanup(release)
		return p
	}
	t.Fatal("no port another process leaves alone in 8 picks")
	return 0
}

// HoldWithoutListening reproduces that collision: the port cannot be bound
// and nothing answers on it. The port is this test's own (heldTestPort): a
// port another job on the runner serves is never judged.
func TestAHeldPortCannotBeBoundAndDoesNotAnswer(t *testing.T) {
	used := map[int]bool{}
	p := heldTestPort(t, func() int { return PickPair(t, used, "test") + 10000 })
	addr := net.JoinHostPort(host, strconv.Itoa(p))
	ln, err := net.Listen("tcp", addr)
	if err == nil {
		ln.Close()
		t.Fatalf("%s could be bound while held", addr)
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("bind %s while held: %v, want address already in use", addr, err)
	}
	if answers(addr) {
		t.Fatalf("%s answered while held without a listener", addr)
	}
}

// A forced collision: the first port picked is served by another process
// (as on a shared runner). The test port skips it, and holds a later one.
func TestHeldTestPortSkipsAPortAnotherProcessServes(t *testing.T) {
	foreign, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Fatal(err)
	}
	defer foreign.Close()
	go func() {
		for {
			c, err := foreign.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	taken := foreign.Addr().(*net.TCPAddr).Port
	used, picks := map[int]bool{}, 0
	p := heldTestPort(t, func() int {
		picks++
		if picks == 1 {
			return taken
		}
		return PickPair(t, used, "test") + 10000
	})
	if p == taken || picks < 2 {
		t.Fatalf("held %d after %d picks; the first pick %d is another process's", p, picks, taken)
	}
	addr := net.JoinHostPort(host, strconv.Itoa(p))
	if ln, err := net.Listen("tcp", addr); err == nil {
		ln.Close()
		t.Fatalf("%s is not held", addr)
	}
}
