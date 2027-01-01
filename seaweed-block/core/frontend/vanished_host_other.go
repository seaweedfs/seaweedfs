//go:build !linux

package frontend

import "net"

// EndIfHostVanishes leaves it to the system when a host is gone.
func EndIfHostVanishes(net.Conn) error { return nil }
