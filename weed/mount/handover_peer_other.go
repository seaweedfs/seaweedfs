//go:build !linux && !windows

package mount

import (
	"errors"
	"net"
)

func peerUID(conn *net.UnixConn) (uint32, error) {
	return 0, errors.New("peer credentials are only read on Linux")
}
