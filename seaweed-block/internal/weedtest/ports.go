// Package weedtest starts real weed clusters (master, volume, filer) for the
// integration tests, and hands out the local TCP ports of every
// process-level harness: outside the host's ephemeral range, claimed
// host-wide, and probed free. Every harness on a host draws from it, so two
// test binaries (two CI jobs on one machine) never hand out the same port.
package weedtest

import (
	"fmt"
	"math/rand"
	"net"
	"os"
	"strconv"
)

// EphemeralRange is the host's range for outgoing connections' source
// ports (Linux ip_local_port_range; the Linux default when unreadable). A
// port in it can be taken by any outgoing connection between the free check
// and the server's bind, so a handed-out port never uses it.
func EphemeralRange() (int, int) {
	lo, hi := 32768, 60999
	if b, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range"); err == nil {
		var a, z int
		if n, _ := fmt.Sscan(string(b), &a, &z); n == 2 && a > 0 && z >= a {
			lo, hi = a, z
		}
	}
	return lo, hi
}

// Span narrows a port range [lo, hi) to this test process's share when
// several process-level test binaries run in parallel on one host (CI
// shards): SWBLOCK_TEST_PORT_SHARD=k of SWBLOCK_TEST_PORT_SHARDS=n
// (1 <= k <= n) gets the k-th of n equal slices, so two shards never draw
// the same port. Unset or invalid, the whole range.
func Span(lo, hi int) (int, int) {
	n, errN := strconv.Atoi(os.Getenv("SWBLOCK_TEST_PORT_SHARDS"))
	k, errK := strconv.Atoi(os.Getenv("SWBLOCK_TEST_PORT_SHARD"))
	if errN != nil || errK != nil || n < 2 || k < 1 || k > n || hi-lo < n {
		return lo, hi
	}
	w := (hi - lo) / n
	return lo + (k-1)*w, lo + k*w
}

// WeedPairRange is the range [20000, hi) of a weed server's HTTP port p,
// whose gRPC port is p+10000, given the host's ephemeral range starting at
// ephemeralLo: every gRPC port stays below the ephemeral range when that
// leaves room, and every HTTP port stays below every gRPC port (hi <= 30000),
// so slicing the HTTP range per shard keeps both kinds of port apart.
func WeedPairRange(ephemeralLo int) (int, int) {
	hi := 30000
	if ephemeralLo-10000 > 20000 && ephemeralLo-10000 < hi {
		hi = ephemeralLo - 10000
	}
	return 20000, hi
}

// FreeWeedPair picks a weed server's port pair (HTTP p, gRPC p+10000) on
// host: this shard's slice of WeedPairRange, neither port in used or in the
// ephemeral range, both claimed host-wide and free to listen on now. It
// marks both in used; false when no pair was found.
func FreeWeedPair(host string, used map[int]bool) (int, bool) {
	lo, hi := EphemeralRange()
	sLo, sHi := Span(WeedPairRange(lo))
	for i := 0; i < 200; i++ {
		p := sLo + rand.Intn(sHi-sLo)
		if used[p] || used[p+10000] {
			continue
		}
		if (p >= lo && p <= hi) || (p+10000 >= lo && p+10000 <= hi) {
			continue
		}
		if !Claim(p) || !Claim(p+10000) {
			continue
		}
		ok := true
		for _, q := range []int{p, p + 10000} {
			l, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(q)))
			if err != nil {
				ok = false
				break
			}
			l.Close()
		}
		if ok {
			used[p], used[p+10000] = true, true
			return p, true
		}
	}
	return 0, false
}
