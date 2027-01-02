package testutil

import (
	"os/exec"
	"syscall"
)

func terminateWithParent(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
}
