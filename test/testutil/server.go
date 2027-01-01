package testutil

import "os/exec"

// ServerCommand is exec.Command for a server that, on Linux, is terminated when
// the test process dies, as one that is killed or times out runs no cleanup.
func ServerCommand(name string, args ...string) *exec.Cmd {
	cmd := exec.Command(name, args...)
	terminateWithParent(cmd)
	return cmd
}
