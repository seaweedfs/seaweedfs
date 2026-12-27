//go:build !windows

package localsink

import (
	"os"
	"syscall"
	"testing"
)

func TestSanitizeFsKeyKeepsColons(t *testing.T) {
	key := "/backup/a:b/c:d.txt"
	if got := sanitizeFsKey(key); got != key {
		t.Errorf("sanitizeFsKey(%q) = %q, want identity", key, got)
	}
}

// only a link that can never be made is skipped, any other failure is retried
func TestSymlinkUnsupported(t *testing.T) {
	for errno, want := range map[syscall.Errno]bool{
		syscall.EPERM:   true,
		syscall.ENOTSUP: true,
		syscall.EACCES:  false,
		syscall.ENOSPC:  false,
	} {
		if got := symlinkUnsupported(&os.LinkError{Op: "symlinkat", Err: errno}); got != want {
			t.Errorf("symlinkUnsupported(%v) = %v, want %v", errno, got, want)
		}
	}
}
