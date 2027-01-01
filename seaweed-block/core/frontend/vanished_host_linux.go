//go:build linux

package frontend

import (
	"errors"
	"net"
	"time"

	"golang.org/x/sys/unix"
)

// vanishedHostLimit is how long a host may leave what TCP asks it unanswered.
// Every initiator gives a silent target up well before that and connects again.
const vanishedHostLimit = 30 * time.Second

// EndIfHostVanishes has the kernel end conn when its host no longer answers: it
// lost its power or its network. A host that has something on the way to it gets
// vanishedHostLimit. An idle one is asked after 10 s and then every 5 s, and is
// gone after 30 to 35 s. With a limit set Linux counts no probes: at Go's interval
// of 15 s, one that is lost would end the connection. A host that is there and
// takes no data for that long is gone too. Without this Linux takes 15 minutes, or
// 2.5 for an idle host. A connection that is not TCP stays as it is.
func EndIfHostVanishes(conn net.Conn) error {
	c, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}
	if err := c.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: 10 * time.Second, Interval: 5 * time.Second}); err != nil {
		return err
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return err
	}
	var set error
	err = raw.Control(func(fd uintptr) {
		set = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(vanishedHostLimit.Milliseconds()))
	})
	return errors.Join(err, set)
}
