//go:build !linux

package testutil

import "os/exec"

func terminateWithParent(*exec.Cmd) {}
