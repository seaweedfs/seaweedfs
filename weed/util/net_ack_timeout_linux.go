//go:build linux

package util

import (
	"net"
	"time"

	"golang.org/x/sys/unix"
)

// setAckTimeout has the kernel end the connection once data sent on it has gone
// unacknowledged for timeout.
func setAckTimeout(c net.Conn, timeout time.Duration) error {
	tcpConn, ok := c.(*net.TCPConn)
	if !ok {
		return nil
	}
	if err := tcpConn.SetKeepAliveConfig(AckTimeoutKeepAlive); err != nil {
		return err
	}
	raw, err := tcpConn.SyscallConn()
	if err != nil {
		return err
	}
	var optErr error
	if err = raw.Control(func(fd uintptr) {
		optErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(timeout/time.Millisecond))
	}); err != nil {
		return err
	}
	return optErr
}
