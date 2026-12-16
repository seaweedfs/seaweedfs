//go:build unix

package durable_test

import (
	"fmt"
	"os"
	"syscall"
)

// forcedDeath: the process was ended by SIGKILL, not by an exit.
func forcedDeath(ps *os.ProcessState) error {
	ws, ok := ps.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		return fmt.Errorf("the child was not ended by SIGKILL: %v", ps)
	}
	return nil
}
