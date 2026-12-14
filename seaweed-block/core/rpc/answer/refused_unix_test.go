//go:build !windows

package answer_test

import (
	"errors"
	"syscall"
	"testing"
)

func isRefusedDial(err error) bool { return errors.Is(err, syscall.ECONNREFUSED) }

func refusedTCPAddress(*testing.T) string { return "127.0.0.1:0" }
