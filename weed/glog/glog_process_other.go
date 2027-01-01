//go:build !unix

package glog

// Windows does not remove a file that is open anyway.
func isProcessRunning(int) bool {
	return false
}
