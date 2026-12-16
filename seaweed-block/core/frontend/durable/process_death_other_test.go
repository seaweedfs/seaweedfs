//go:build !unix

package durable_test

import (
	"fmt"
	"os"
)

// forcedDeath: no signals here; TerminateProcess leaves exit code 1, so a
// zero exit (a normal end) is refused.
func forcedDeath(ps *os.ProcessState) error {
	if ps.Success() {
		return fmt.Errorf("the child exited normally: %v", ps)
	}
	return nil
}
