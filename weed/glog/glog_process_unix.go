//go:build unix

package glog

import "syscall"

func isProcessRunning(id int) bool {
	err := syscall.Kill(id, 0)
	return err == nil || err == syscall.EPERM
}
