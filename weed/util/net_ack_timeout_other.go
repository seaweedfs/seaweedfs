//go:build !linux

package util

import (
	"net"
	"time"
)

func setAckTimeout(_ net.Conn, _ time.Duration) error { return nil }
