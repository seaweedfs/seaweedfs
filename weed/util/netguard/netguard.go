// Package netguard refuses outbound connections to addresses a server with
// cluster-internal reach must not be steered to, such as the cloud instance
// metadata service.
package netguard

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// LookupIPAddr resolves a host to one or more IP addresses. It is a variable
// so tests can substitute a deterministic resolver.
var LookupIPAddr = net.DefaultResolver.LookupIPAddr

// Policy is which addresses besides public ones a connection may reach.
// Metadata-service, link-local, unspecified and interface-local addresses are
// refused under every policy.
type Policy int

const (
	// Public allows only public addresses.
	Public Policy = iota
	// Private also allows RFC 1918 and CGNAT addresses, where cluster peers
	// legitimately sit.
	Private
	// Local also allows loopback, for endpoints an operator configured, which
	// may be a sidecar on the same host.
	Local
)

// blockedIMDSHosts lists hostnames that target cloud instance metadata
// services (IMDS). These are blocked regardless of how they happen to
// resolve, because some environments alias the IMDS address under a name.
var blockedIMDSHosts = map[string]struct{}{
	"metadata.google.internal": {},
	"metadata":                 {},
}

// IsMetadataHost reports whether host names a cloud instance metadata service.
func IsMetadataHost(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	_, ok := blockedIMDSHosts[host]
	return ok
}

// metadataIPs are instance metadata service addresses. 169.254.169.254 is
// link-local and already refused, but is named so the log is unambiguous.
// AWS's IPv6 fd00:ec2::254 is unique-local and Alibaba's 100.100.100.200 is in
// the CGNAT range, so the Private and Local policies would otherwise allow them.
var metadataIPs = []net.IP{
	net.ParseIP("169.254.169.254"),
	net.ParseIP("fd00:ec2::254"),
	net.ParseIP("100.100.100.200"),
}

// cgnatNet is the RFC 6598 carrier-grade NAT range (100.64.0.0/10). The
// stdlib's IsPrivate covers RFC 1918 but not CGNAT, so check it explicitly.
var cgnatNet = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

// CheckIP rejects an address that policy does not let endpoint reach.
func CheckIP(endpoint string, ip net.IP, policy Policy) error {
	if ip == nil {
		return nil
	}
	for _, metadataIP := range metadataIPs {
		if ip.Equal(metadataIP) {
			return fmt.Errorf("remote endpoint %q targets instance metadata service %s", endpoint, ip)
		}
	}
	switch {
	case ip.IsLoopback() && policy != Local:
		return fmt.Errorf("remote endpoint %q resolves to loopback address %s", endpoint, ip)
	case ip.IsUnspecified():
		return fmt.Errorf("remote endpoint %q resolves to unspecified address %s", endpoint, ip)
	case ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast():
		return fmt.Errorf("remote endpoint %q resolves to link-local address %s", endpoint, ip)
	case ip.IsInterfaceLocalMulticast():
		return fmt.Errorf("remote endpoint %q resolves to interface-local address %s", endpoint, ip)
	}
	if policy == Public {
		switch {
		case ip.IsPrivate():
			return fmt.Errorf("remote endpoint %q resolves to private address %s", endpoint, ip)
		case cgnatNet.Contains(ip):
			return fmt.Errorf("remote endpoint %q resolves to CGNAT address %s", endpoint, ip)
		}
	}
	// IPv6 transition addresses embed an IPv4 destination that routes to the
	// same host wherever the matching relay exists (common in IPv6-only cloud).
	// net.IP only normalizes ::ffff: mapped addresses, so pull the embedded
	// IPv4 out of the other forms and re-check it against the deny list.
	if embedded := embeddedTransitionIPv4(ip); embedded != nil {
		return CheckIP(endpoint, embedded, policy)
	}
	return nil
}

// embeddedTransitionIPv4 returns the IPv4 address carried by an IPv6 transition
// address -- NAT64 64:ff9b::/96 (RFC 6052), 6to4 2002::/16 (RFC 3056), Teredo
// 2001:0000::/32 (RFC 4380), and the deprecated IPv4-compatible ::/96 (RFC
// 4291) -- or nil when ip is not one of those. IPv4-mapped ::ffff:0:0/96 is
// excluded because net.IP already normalizes it via To4.
func embeddedTransitionIPv4(ip net.IP) net.IP {
	v6 := ip.To16()
	if v6 == nil || ip.To4() != nil {
		return nil
	}
	switch {
	case v6[0] == 0x00 && v6[1] == 0x64 && v6[2] == 0xff && v6[3] == 0x9b && allZero(v6[4:12]):
		return net.IPv4(v6[12], v6[13], v6[14], v6[15])
	case v6[0] == 0x20 && v6[1] == 0x02:
		return net.IPv4(v6[2], v6[3], v6[4], v6[5])
	case v6[0] == 0x20 && v6[1] == 0x01 && v6[2] == 0x00 && v6[3] == 0x00:
		// Teredo obfuscates the client IPv4 as its ones' complement.
		return net.IPv4(v6[12]^0xff, v6[13]^0xff, v6[14]^0xff, v6[15]^0xff)
	case allZero(v6[:12]):
		// IPv4-compatible ::a.b.c.d; :: and ::1 are already handled above.
		return net.IPv4(v6[12], v6[13], v6[14], v6[15])
	}
	return nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// The addresses of a name share dialTimeout, or what is left of the request's
// time, as in net.Dialer: one that does not answer leaves time for the others.
const (
	dialTimeout    = 30 * time.Second
	minDialTimeout = 2 * time.Second
)

// dialAddress is a variable so tests can stand in for the network.
var dialAddress = util.OutboundDialContext

// DialContext returns a DialContext that resolves the host itself and applies
// CheckIP to every resolved address immediately before dialing. This closes
// the DNS-rebinding window between an up-front check of endpoint and the
// actual TCP connect: even if its DNS flips to a blocked address afterwards,
// the dial is refused.
func DialContext(endpoint string, policy Policy) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			return nil, splitErr
		}
		// If the host is already a literal IP just validate and dial it.
		if ip := net.ParseIP(host); ip != nil {
			if err := CheckIP(endpoint, ip, policy); err != nil {
				return nil, err
			}
			return util.OutboundDialContext(ctx, network, addr)
		}
		// Otherwise resolve, validate every answer, and dial the IPs that
		// pass the deny list until one answers. Using a literal-IP target prevents the
		// kernel resolver in net.Dialer from looking the name up a second
		// time inside Dial and getting a different answer.
		addrs, lookupErr := LookupIPAddr(ctx, host)
		if lookupErr != nil {
			return nil, fmt.Errorf("resolve remote endpoint host %q: %w", host, lookupErr)
		}
		var allowed []net.IP
		var firstBlockErr, firstDialErr error
		for _, a := range addrs {
			if err := CheckIP(endpoint, a.IP, policy); err != nil {
				if firstBlockErr == nil {
					firstBlockErr = err
				}
				continue
			}
			allowed = append(allowed, a.IP)
		}
		ctx, cancelAll := context.WithTimeout(ctx, dialTimeout)
		defer cancelAll()
		deadline, _ := ctx.Deadline()
		for i, ip := range allowed {
			dialCtx, cancel := context.WithTimeout(ctx, max(time.Until(deadline)/time.Duration(len(allowed)-i), minDialTimeout))
			conn, err := dialAddress(dialCtx, network, net.JoinHostPort(ip.String(), port))
			cancel()
			if err == nil {
				return conn, nil
			}
			if firstDialErr == nil {
				firstDialErr = err
			}
		}
		if firstDialErr != nil {
			return nil, firstDialErr
		}
		if firstBlockErr != nil {
			return nil, firstBlockErr
		}
		return nil, fmt.Errorf("resolve remote endpoint host %q: no addresses", host)
	}
}
