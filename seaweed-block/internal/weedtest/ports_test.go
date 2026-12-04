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

// HoldWithoutListening reproduces that collision: the port cannot be bound
// and nothing answers on it.
func TestAHeldPortCannotBeBoundAndDoesNotAnswer(t *testing.T) {
	p := PickPair(t, map[int]bool{}, "test") + 10000
	addr := net.JoinHostPort(host, strconv.Itoa(p))
	HoldWithoutListening(t, p)
	ln, err := net.Listen("tcp", addr)
	if err == nil {
		ln.Close()
		t.Fatalf("%s could be bound while held", addr)
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("bind %s while held: %v, want address already in use", addr, err)
	}
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		c.Close()
		t.Fatalf("%s answered while held without a listener", addr)
	}
}
